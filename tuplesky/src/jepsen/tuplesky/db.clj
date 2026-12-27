(ns jepsen.tuplesky.db
  "Provisions a TupleSky domain across the test's nodes and runs one voter on
  each.

  The domain is provisioned once, on the control node, by the TupleSky test
  harness: `coord-harness provision --hosts n1=HOST:API:PEER,...` writes a
  signed genesis, an endpoint catalog, and one self-contained bundle per
  voter whose certificates carry that voter's host. Each node gets its
  bundle and the `coordd` binary, initializes its store once, and runs
  `coordd` from inside the bundle. The run directory stays on the control
  node, where the clients' shims read it for their credentials.

  These are fixture credentials from the harness's test authority. See
  docs/operations/multi-host-test.md in the TupleSky repository for what the
  harness does and does not promise."
  (:require [cheshire.core :as json]
            [clojure.java.io :as io]
            [clojure.java.shell :as shell]
            [clojure.string :as str]
            [clojure.tools.logging :refer [info warn]]
            [jepsen [control :as c]
                    [core :as jepsen]
                    [db :as db]
                    [nemesis :as n]
                    [store :as store]
                    [util :as util :refer [meh]]]
            [jepsen.control.util :as cu]
            [jepsen.tuplesky.sockets :as sockets]
            [jepsen.tuplesky.wan :as wan]
            [slingshot.slingshot :refer [throw+]]))

(def dir "/opt/tuplesky")
(def binary (str dir "/coordd"))

(def coordctl
  "Where `coordctl` goes on a node, beside coordd, when the test activates
  replicated features."
  (str dir "/coordctl"))

(def ^:dynamic *root*
  "Where the bundles of the cluster in use are: a restored one's are beside
  the first one's (jepsen.tuplesky.restore)."
  dir)

(defn bundle
  "The directory a node's bundle is unpacked to."
  [n]
  (str *root* "/n" n))

(defn logfile [n] (str (bundle n) "/coordd.log"))

(defn sockets
  "The voter's UDP sockets, API and peer plane, every 10 s: a Send-Q that
  stops draining under a partition shows there (see
  jepsen.tuplesky.sockets)."
  [test]
  {:log     (str dir "/sockets.log")
   :pidfile (str dir "/sockets.pid")
   :flags   "-uanm"
   :ports   [(:api-port test) (:peer-port test)]})
(defn pidfile [n] (str (bundle n) "/coordd.pid"))

(defn voter
  "One-based voter number of a node."
  [test node]
  (let [i (.indexOf ^java.util.List (vec (:nodes test)) node)]
    (when (neg? i)
      (throw+ {:type ::unknown-node, :node node}))
    (inc i)))

(defn admin-socket
  "The voter's admin socket (task-d99), beside its state, which the
  bundle's configuration puts in the bundle itself. A build before
  task-d99 opens none."
  [n]
  (str (bundle n) "/admin.sock"))

(defn features-file
  "Where a voter's `coordctl feature status` is kept, at :genesis (once
  every voter is submittable, before any activation), :start (after the
  activation), :late (after the activation under load, --activate-after)
  or :end (before its logs are taken)."
  [n at]
  (str (bundle n) "/features-" (name at) ".txt"))

(defn active-set
  "The features a `coordctl feature status` text says are active, as a set
  of names; empty when none is, or the text has no `active` line."
  [text]
  (or (some (fn [line]
              (when-let [[_ names] (re-find #"^active (\S+)$" line)]
                (if (= "-" names) #{} (set (str/split names #",")))))
            (str/split-lines (or text "")))
      #{}))

(defn status-holds?
  "Whether a `coordctl feature status` text says every one of `features`
  is active at this voter and, where this voter leads, that every voter it
  lists holds them all: the leader's view is the domain's."
  [features text]
  (let [lines  (str/split-lines (or text ""))
        leads? (some #(and (str/starts-with? % "epoch ")
                           (str/includes? % "(this node)"))
                     lines)
        held   (keep #(second (re-find #"^voter \S+ .* held (\S+)$" %)) lines)]
    (boolean
      (and (every? (active-set text) features)
           (or (not leads?)
               (and (seq held)
                    (every? (fn [h] (every? (set (str/split h #",")) features))
                            held)))))))

(defn- admin!
  "Runs `coordctl <command> --socket <voter n's admin socket> <args>` on
  this node as root for at most `secs`, and returns [exit text], whatever
  its exit: 1 is a refusal, 2 a node it cannot reach, 124 one that did not
  answer in time."
  [secs command n args]
  (let [out (c/su (c/exec :bash :-c
                          (str "timeout " secs " " coordctl " " command
                               " --socket " (admin-socket n) " "
                               (str/join " " args) " 2>&1; echo \"exit=$?\"")))
        [_ text code] (re-find #"(?s)^(.*?)\n?exit=(\d+)$" out)]
    [(parse-long code) text]))

(defn coordctl!
  "`coordctl feature <args>` on voter n: [exit text], as admin!. A follower
  refuses, and so does a leader still missing a voter's advertisement. A
  voter paused under --activate-after doesn't answer."
  [n & args]
  (admin! 5 "feature" n args))

(defn revoke-session!
  "`coordctl session revoke <id>` on voter n: [exit text], as admin!. A
  leader answers within 15 s."
  [n id]
  (admin! 20 "session" n ["revoke" id]))

(defn save-status!
  "Keeps voter n's `coordctl feature status` in its features file at `at`,
  or says the node has no admin socket. Bounded at 3 s, for a paused
  voter."
  [n at]
  (c/su (c/exec :bash :-c
                (str "if [ -S " (admin-socket n) " ]; then timeout 3 "
                     coordctl " feature --socket " (admin-socket n) " status > "
                     (features-file n at) " 2>&1; else echo 'no admin socket' > "
                     (features-file n at) "; fi"))))

(defn activate!
  "Activates the test's :activate features through this node's admin
  socket, in order, and waits until this voter reports them all active
  and, where it leads, every voter holding them, then keeps its status in
  features-start.txt. Every node asks: a follower is refused, and the
  leader is refused until every voter's advertisement has reached it, so
  each asks again until its own view holds. A node without an admin socket
  (a pair's base, built before task-d99) is left as it is, and says so in
  the file. Throws when the features are not held within `timeout-ms`, so
  a run of an inactive build is not measured. With `features` and `at`,
  activates those instead and keeps the status in the file for `at`
  (LateActivation's, under load)."
  ([test node timeout-ms]
   (activate! test node (:activate test) timeout-ms :start))
  ([test node features timeout-ms at]
  (let [n        (voter test node)
        socket?  (= "yes" (c/exec :bash :-c (str "test -S " (admin-socket n)
                                                  " && echo yes || echo no")))]
    (if-not socket?
      (do (info "Voter" n "has no admin socket; no feature activated")
          (save-status! n at))
      (let [deadline (+ (System/currentTimeMillis) timeout-ms)]
        (loop []
          (let [[_ text] (coordctl! n "status")]
            (cond
              (status-holds? features text)
              (do (info "Voter" n "holds" (str/join "," features))
                  (save-status! n at))

              (< deadline (System/currentTimeMillis))
              (throw+ {:type ::features-not-held, :node node
                       :features features, :status text})

              :else
              (do (when-let [f (first (remove (active-set text) features))]
                    (coordctl! n "activate" f))
                  (Thread/sleep 1000)
                  (recur))))))))))

(defn activates?
  "Whether the test activates replicated features, at setup or under load."
  [test]
  (boolean (or (seq (:activate test)) (seq (:features (:activate-after test))))))

(defn jwt-claims
  "The claims of a compact JWS (`header.payload.signature`), parsed from
  its base64url payload, unverified: coordd verifies the genesis it boots
  from, and this only reads what it names."
  [token]
  (let [payload (second (str/split (str/trim token) #"\."))]
    (when-not payload
      (throw+ {:type ::not-a-jwt}))
    (json/parse-string
      (String. (.decode (java.util.Base64/getUrlDecoder)
                        ^String (str/replace payload #"=+$" ""))
               "UTF-8"))))

(defn genesis-features
  "The provisioned domain's harness record (the run directory's
  harness.json) and the replicated features its signed genesis names,
  active at every voter from its first boot (task-d121): [harness set].
  A genesis that names none, or a build before task-d121 whose genesis
  has no such field, gives the empty set."
  [run]
  (let [harness  (json/parse-string (slurp (io/file run "harness.json")))
        manifest (get harness "manifest" (str run "/genesis.json"))]
    [harness (set (get (jwt-claims (slurp manifest)) "features"))]))

(defn check-control!
  "Throws unless a --featureless-genesis run's domain is the control it
  claims to be: a genesis naming no feature, from a harness that did not
  say it named them (`featureless_genesis` false). A harness before
  task-d121 C5c writes no such field, and its genesis names none."
  [harness genesis]
  (when (or (seq genesis) (false? (get harness "featureless_genesis")))
    (throw+ {:type     ::mislabelled-control
             :genesis  (vec (sort genesis))
             :featureless-genesis (get harness "featureless_genesis")})))

(defn names
  "A feature set as `coordctl feature status` prints it: comma-separated
  in name order, - for none."
  [features]
  (if (seq features) (str/join "," (sort features)) "-"))

(defn check-genesis!
  "Requires this voter's active features, once every voter is submittable
  and before any activation, to be exactly the genesis's `features`, and
  keeps its status in features-genesis.txt; throws otherwise, before the
  nemesis and the workload, so a run of a domain that did not start with
  them is not measured. Asks for up to 15 s, for an admin socket not yet
  answering. A node without an admin socket (a build before task-d99)
  can't say, and says so in the file instead."
  [test node features]
  (let [n       (voter test node)
        socket? (= "yes" (c/exec :bash :-c (str "test -S " (admin-socket n)
                                                 " && echo yes || echo no")))]
    (if-not socket?
      (do (info "Voter" n "has no admin socket; its genesis features not checked")
          (save-status! n :genesis))
      (let [deadline (+ (System/currentTimeMillis) 15000)]
        (loop []
          (let [[code text] (coordctl! n "status")
                active      (active-set text)]
            (cond
              (and (zero? code) (= features active))
              (do (info "Voter" n "starts with" (names features)
                        "active, as its genesis names")
                  (save-status! n :genesis))

              (< deadline (System/currentTimeMillis))
              (do (meh (save-status! n :genesis))
                  (throw+ {:type     ::start-features-mismatch
                           :node     node
                           :expected (names features)
                           :actual   (names active)
                           :exit     code
                           :status   text}))

              :else
              (do (Thread/sleep 1000)
                  (recur)))))))))

(declare running-nodes)

(def late-retry-secs
  "Seconds between --activate-after's attempts."
  20)

(def late-attempts
  "How many times --activate-after asks, at most: the first and its
  retries."
  10)

(defrecord LateActivation [features held]
  n/Reflection
  (fs [_] #{:activate})

  n/Nemesis
  (setup! [this _] this)

  ; The generator asks again every LATE-RETRY-SECS until every voter holds
  ; the features. An attempt while a voter's coordd is down (killed and
  ; not yet restarted) is deferred at once, with the nodes it waits for,
  ; rather than waiting out the minute, since the restart is the
  ; nemesis's own next operation. Otherwise every node asks, as at setup,
  ; and each has a minute; a node that is paused or cut off doesn't hold
  ; them in that minute, which is recorded, not thrown, and the next
  ; attempt asks again. Once all hold, later attempts say :held-already.
  (invoke! [_ test op]
    (if @held
      (assoc op :value :held-already)
      (let [down (remove (running-nodes test (:nodes test)) (:nodes test))]
        (if (seq down)
          (assoc op :value {:deferred (vec (sort down))})
          (let [got (c/on-nodes test
                                (fn [test node]
                                  (try (activate! test node features 60000 :late)
                                       :held
                                       (catch Throwable e
                                         (warn "Voter" (voter test node) "did not hold"
                                               (str/join "," features) ":" (.getMessage e))
                                         :not-held))))]
            (when (every? #{:held} (vals got))
              (reset! held true))
            (assoc op :value (into (sorted-map) got)))))))

  (teardown! [_ _]))

(defn late-activation-package
  "The replicated features of --activate-after, activated under load,
  :secs into the workload (tuplesky-test schedules the operation); nil for
  none."
  [{:keys [features]}]
  (when (seq features)
    {:nemesis (LateActivation. features (atom false))
     :perf    #{{:name  "activate"
                 :fs    #{:activate}
                 :color "#A0C8E8"}}}))

(defn hosts-spec
  "The harness's host list: every node a voter, at its own name, on the
  test's fixed ports."
  [test]
  (->> (:nodes test)
       (map-indexed (fn [i node]
                      (str "n" (inc i) "=" node ":" (:api-port test) ":"
                           (:peer-port test))))
       (str/join ",")))

(defn sh!
  "Runs a local command, throwing on a nonzero exit."
  [& args]
  (let [{:keys [exit out err]} (apply shell/sh args)]
    (when-not (zero? exit)
      (throw+ {:type ::local-command-failed, :cmd args, :exit exit
               :out out, :err err}))
    out))

(defn provision!
  "Provisions the domain into the test's run directory on the control node
  and packs each voter's bundle for upload. Returns the replicated
  features its genesis names (genesis-features). With
  :featureless-genesis, provisions the control, whose genesis names none
  (COORD_HARNESS_FEATURELESS_GENESIS, task-d121 C5c), and throws unless it
  is one (check-control!). With :restores, a backup's directory, provisions
  the successor that restores it."
  [test]
  (let [run   (:run-dir test)
        extra (when (:featureless-genesis test)
                [:env (assoc (into {} (System/getenv))
                             "COORD_HARNESS_FEATURELESS_GENESIS" "true")])]
    (info "Provisioning a TupleSky domain in" run "for" (hosts-spec test)
          (if extra "with a featureless genesis" ""))
    (apply sh! (str (:bin-dir test) "/coord-harness") "provision"
           "--dir" run "--hosts" (hosts-spec test)
           (concat (when-let [backup (:restores test)] ["--restores" backup])
                   extra))
    (let [[harness genesis] (genesis-features run)]
      (when (:featureless-genesis test)
        (check-control! harness genesis))
      (info "The genesis names" (names genesis) "active from the first boot")
      (doseq [i (range 1 (inc (count (:nodes test))))]
        (sh! "tar" "czf" (str run "/n" i ".tgz") "-C" run (str "n" i)))
      genesis)))

(defn await-log!
  "Waits until the last line of `n`'s log matching `pattern` also matches
  `wanted`."
  [n pattern wanted timeout-ms what]
  (util/await-fn
    (fn []
      (let [line (c/exec :bash :-c
                         (str "grep -E '" pattern "' " (logfile n)
                              " | tail -n 1 || true"))]
        (when-not (re-find wanted line)
          (throw+ {:type ::not-yet, :what what, :last line}))
        line))
    {:log-message (str "Waiting for voter " n ": " what)
     :timeout     timeout-ms}))

(defn daemon-env
  "The environment coordd starts with: the test's :voter-env (names to
  values), and TOKIO_WORKER_THREADS when it sets :voter-workers, which tokio
  reads for its runtime's worker count, so co-located voters can run fewer
  than one worker per host core. Nil when neither is set, which leaves the
  environment as start-stop-daemon's."
  [test]
  (let [env (cond-> (into {} (map (fn [[k v]] [(keyword k) (str v)]))
                          (:voter-env test))
              (:voter-workers test)
              (assoc :TOKIO_WORKER_THREADS (str (:voter-workers test))))]
    (not-empty env)))

(defn start!
  "Starts coordd from the node's bundle."
  [test node]
  (let [n (voter test node)]
    (c/su
      (cu/start-daemon!
        (cond-> {:logfile (logfile n)
                 :pidfile (pidfile n)
                 :chdir   (bundle n)}
          (daemon-env test) (assoc :env (daemon-env test)))
        binary
        :--config "coordd.toml"))))

(defn store-file
  "The voter's store database, the newest generation's `domain.redb` under
  its bundle, or nil when there is none. `ls` fails on a voter with no
  generation, such as one the wipe cell wiped, and `meh` returns what that
  threw rather than nil, so only a string is read."
  [n]
  (some-> (meh (c/exec :ls :-1 (c/lit (str (bundle n) "/state/gen-*/domain.redb"))))
          (#(when (string? %) %))
          str/split-lines
          last
          str/trim
          not-empty))

(defn led-ballot
  "The highest ballot this voter's log says it led (`this voter leads ballot
  N`, over all its boots), or nil when it led none."
  [n]
  ; grep exits 1 on a log without the line, and `meh` returns what that
  ; threw rather than nil.
  (some->> (meh (c/exec :grep :-oE "^this voter leads ballot [0-9]+" (logfile n)))
           (#(when (string? %) %))
           str/split-lines
           (keep #(some-> (re-find #"[0-9]+$" %) parse-long))
           seq
           (reduce max)))

(defn led-node
  "The voter leading the highest ballot any voter's log names (led-ballot),
  or nil when none names one: what primaries and the wipe cell take."
  [test]
  (let [led (->> (c/on-nodes test (fn [test node] (led-ballot (voter test node))))
                 (filter val))]
    (when (seq led)
      (key (apply max-key val led)))))

(defn running-nodes
  "The nodes among `nodes` whose coordd runs, by its pidfile: what a
  follower partition (jepsen.tuplesky.nemesis/follower-grudge) may cut
  off, so never a voter a kill has taken down."
  [test nodes]
  (->> (c/on-nodes test nodes
                   (fn [test node]
                     (boolean (meh (c/su (cu/daemon-running? (pidfile (voter test node))))))))
       (filter val)
       (map key)
       set))

(defn kill!
  "Kills coordd outright."
  [test node]
  (c/su (cu/stop-daemon! "coordd" (pidfile (voter test node)))))

(defn wipe!
  "Kills coordd and deletes the voter's store: its state and journal roots
  under its bundle (#313 T9's wipe fault). The bundle's configuration and
  credentials stay. coordd refuses to start on a node without a store, and
  the DB's start! skips a wiped node, so it stays down for good."
  [test node]
  (kill! test node)
  (let [b (bundle (voter test node))]
    (c/su (c/exec :rm :-rf (str b "/state") (str b "/journal")))))

(defn wiped
  "The nodes whose store a wipe deleted in this test, as a set."
  [test]
  (set (some-> (:db test) :wiped deref)))

(declare saves-end?)

; `provisioned` holds, once the domain is provisioned, the replicated
; features its genesis names (provision!); `wiped`, the nodes whose store
; a wipe deleted (wipe!), which never start again.
(defrecord DB [provisioned wiped]
  db/DB
  (setup! [this test node]
    ; One provisioning for the whole test, whichever node gets here first.
    (locking provisioned
      (when-not @provisioned
        (reset! provisioned (provision! test))))
    (let [n    (voter test node)
          peers (dec (count (:nodes test)))]
      (c/su
        (c/exec :mkdir :-p dir)
        (c/upload [(str (:bin-dir test) "/coordd")] binary)
        (c/exec :chmod :+x binary)
        ; coordctl beside it, where the build has one, for the genesis
        ; check and any activation.
        (when (.exists (io/file (str (:bin-dir test) "/coordctl")))
          (c/upload [(str (:bin-dir test) "/coordctl")] coordctl)
          (c/exec :chmod :+x coordctl))
        (c/upload [(str (:run-dir test) "/n" n ".tgz")] (str dir "/bundle.tgz"))
        (c/exec :tar :xzf (str dir "/bundle.tgz") :-C dir)
        (c/exec :rm (str dir "/bundle.tgz"))
        ; A store is initialized once; init refuses one that exists.
        (c/cd (bundle n)
              (c/exec binary :--config "coordd.toml" :init)))
      ; The WAN profile before coordd starts, so its connections are
      ; dialed over the shaped network (see wan/shape-node!).
      (wan/shape-node! test (:wan test) node)
      (start! test node)
      (sockets/start! (sockets test))
      (await-log! n "^coordd phase=" #"phase=live" 60000 "live")
      ; Every voter up before anyone waits for the mesh.
      (jepsen/synchronize test)
      (await-log! n "^peers connected=" (re-pattern (str "=" peers " of"))
                  120000 "peer plane meshed")
      (await-log! n "^voters submittable=" (re-pattern (str "=" peers " of"))
                  120000 "collector links up")
      (jepsen/synchronize test)
      ; Every voter starts with exactly the features its genesis names
      ; (task-d121), before anything activates more.
      (check-genesis! test node @provisioned)
      (jepsen/synchronize test 60)
      ; The replicated features the test asks for (task-d99), active and
      ; held at every voter before the nemesis and the workload.
      (when (seq (:activate test))
        (activate! test node 60000)
        (jepsen/synchronize test 120))))

  (teardown! [this test node]
    (meh (kill! test node))
    ; The WAN nemesis leaves its profile for this, after coordd stopped.
    (meh (wan/clear-node! test node))
    (sockets/stop! (sockets test))
    (c/su (c/exec :rm :-rf dir)))

  ; The store comes too, before teardown removes it: a voter that stops on
  ; a release contradicting its own execution leaves the orders to compare
  ; only there. coordd is killed first (the teardown kills it anyway): a
  ; copy taken while it commits can read one commit's header and pages a
  ; later commit reused, while a copy of a killed store is a crash image,
  ; which redb recovers to its last commit.
  db/LogFiles
  (log-files [this test node]
    (let [n (voter test node)]
      (meh (kill! test node))
      (let [store (store-file n)]
        (cond-> {(logfile n)                  "coordd.log"
                 (:log (sockets test))       "sockets.log"
                 (features-file n :genesis) "features-genesis.txt"}
          store                 (assoc store "domain.redb")
          (seq (:activate test)) (assoc (features-file n :start) "features-start.txt")
          (saves-end? this test) (assoc (features-file n :end) "features-end.txt")
          (seq (:features (:activate-after test))) (assoc (features-file n :late) "features-late.txt")))))

  ; The leader is the voter that led the highest ballot any log names: a
  ; new leader logs its ballot when it takes it, and a deposed one's lines
  ; name only lower ones. Best-effort, as db/Primary allows: between a
  ; leader's death and the next election it is still the one named. With
  ; no ballot led yet, a random voter.
  db/Primary
  (primaries [this test]
    [(or (led-node test) (rand-nth (:nodes test)))])

  (setup-primary! [this test node])

  db/Process
  (start! [this test node]
    (if (contains? @wiped node)
      (info "Not starting" node "- its store was wiped")
      (start! test node)))

  ; The features as they stand before each kill: Jepsen kills the DB before
  ; it takes the logs, so the last of these is the status at the end, and
  ; shows whether restarts in the run kept them.
  (kill! [this test node]
    (when (saves-end? this test)
      (meh (save-status! (voter test node) :end)))
    (kill! test node))

  ; By process name (pkill), not cu/grepkill!: its `pgrep -f pattern |
  ; xargs kill` can list its own xargs, still a fork of the `bash -c`
  ; that names the pattern, and xargs then stops itself, so the pause
  ; never returns and holds the nemesis (seen in the etcd baseline).
  db/Pause
  (pause!  [this test node] (c/su (cu/signal! "coordd" "STOP")))
  (resume! [this test node] (c/su (cu/signal! "coordd" "CONT"))))

(defn saves-end?
  "Whether a voter's status is kept at the end (features-end.txt): when
  the test activates features, or its genesis names some, so a restart
  that lost them shows."
  [db test]
  (boolean (or (activates? test) (seq @(:provisioned db)))))

(defn db
  "A TupleSky DB."
  []
  (DB. (atom nil) (atom #{})))
