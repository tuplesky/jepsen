(ns jepsen.tuplesky
  "Jepsen tests for TupleSky.

  Every node runs one voter of a TupleSky domain (see jepsen.tuplesky.db),
  and every client drives the domain through its native API with the
  `coord-jepsen` shim (see jepsen.tuplesky.client). The etcd test cannot be
  used instead: TupleSky's etcd face is Kine, which serves only the
  transaction shapes Kubernetes sends."
  (:require [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.tools.logging :refer [info warn]]
            [jepsen [checker :as checker]
                    [cli :as cli]
                    [generator :as gen]
                    [random :as rand]
                    [store :as store]
                    [tests :as tests]]
            [jepsen.checker.timeline :as timeline]
            [jepsen.independent :as independent]
            [jepsen.os.debian :as debian]
            [jepsen.tests.cycle [append :as append]
                                [wr :as wr]]
            [jepsen.tests.linearizable-register :as lr]
            [jepsen.tuplesky [barrier :as barrier]
                             [client :as client]
                             [db :as db]
                             [disk :as disk]
                             [lease :as lease]
                             [nemesis :as tn]
                             [restore :as restore]
                             [session :as session]
                             [transfer :as transfer]
                             [wan :as wan]
                             [watch :as watch]]
            [knossos.model :as model]))

(defn append-workload
  "Elle list-append: transactions of appends and reads over a few lists,
  checked for strict serializability."
  [opts]
  (assoc (append/test {:key-count          (:key-count opts 3)
                       :key-dist           (:key-dist opts :exponential)
                       :max-txn-length     4
                       :consistency-models [:strict-serializable]})
         :client (client/client)))

(defn read-only
  "A wr transaction with its writes turned into reads of the same keys."
  [txn]
  (mapv (fn [[f k _ :as mop]] (if (= :w f) [:r k nil] mop)) txn))

(defn with-read-ratio
  "Makes about `ratio` of a wr workload's transactions read-only. Elle's
  wr-txns picks a read or a write for each operation of a transaction,
  half each, so the reads are then ratio + (1 - ratio) / 2 of the
  operations: 0.6 makes about 80%. Writes stay unique per key, since a
  value a read-only transaction would have written is simply never
  written. A ratio of 0 leaves the workload as it is."
  [ratio workload]
  (if (pos? ratio)
    (update workload :generator
            (fn [g]
              (gen/map (fn [op]
                         (if (< (rand/double) ratio)
                           (update op :value read-only)
                           op))
                       g)))
    workload))

(defn wr-workload
  "Elle rw-register: transactions of writes and reads over a few registers,
  checked for strict serializability; --read-ratio makes some of them
  read-only."
  [opts]
  (->> (assoc (wr/test {:key-count          (:key-count opts 3)
                        :key-dist           (:key-dist opts :exponential)
                        :max-txn-length     4
                        :consistency-models [:strict-serializable]})
              :client (client/client))
       (with-read-ratio (:read-ratio opts 0))))

(def etcd-register-quirks
  "The three ways the etcd mix's first generator (through `2057754`)
  differed from jepsen-io/etcd's register test's own expression, each one
  selectable with --etcd-register-quirks (#98):
  :on-threads    the first n threads of the whole test read, through
                 gen/any over two gen/on-threads, in place of gen/reserve;
                 the default, since it is etcd's runs' own split (below);
  :process-limit gen/process-limit 20 over each key: it left whole key
                 groups idle (in its runs one group of 3 at 30 clients and
                 6 of 12 at 120), because the concurrent generator's update
                 handed a key's generator the whole test's context, so a key
                 that met an update before its first op kept the first 20
                 threads of the test, which can hold none of its group's
                 (this Jepsen's jepsen.independent hands it the group's
                 since);
  :jitter        each key limited to a random 0.9-1.0 of --per-key-limit;
  :whole-test-update
                 a key's generator updated in the whole test's context, as
                 the concurrent generator updated it through 61704ff, which
                 is what let :process-limit starve groups
                 (whole-test-concurrent-generator),
                 so that generator can run on this Jepsen: all four are it."
  #{:on-threads :process-limit :jitter :whole-test-update})

(def etcd-register-default-quirks
  "The etcd mix as it runs unless told otherwise: on-threads alone."
  #{:on-threads})

(defn etcd-register-key-generator
  "One key's generator of the etcd mix, with these quirks (a subset of
  etcd-register-quirks): with none, jepsen-io/etcd's register test's own
  expression, `(->> (gen/mix [w cas]) (gen/reserve n r) (gen/limit
  ops-per-key))`, n the node count.

  That expression's reader split differs by Jepsen. etcd's runs (its
  Jepsen 0.3.11, generator 0.1.1) reserve threads 0 to n - 1 of the whole
  test, so the first n threads read and every other mixes write and cas;
  :on-threads draws exactly that, from each thread's own number. This
  Jepsen's gen/reserve (generator 0.1.5) reserves the first n threads of
  the context it is first shown, the key's group's when an op comes first
  and the whole test's when an update does, so its reader share depends on
  timing: it is selectable (quirks none) and not the default."
  [opts quirks]
  (let [n       (count (:nodes opts))
        limit   (:per-key-limit opts 100)
        reader? (fn [thread] (and (integer? thread) (< thread n)))
        mix     (gen/mix [lr/w lr/cas])]
    (cond->> (if (:on-threads quirks)
               (gen/any (gen/on-threads reader? lr/r)
                        (gen/on-threads (complement reader?) mix))
               (gen/reserve n lr/r mix))
      true                    (gen/limit (if (:jitter quirks)
                                           (* (+ (rand/double 0.1) 0.9) limit)
                                           limit))
      (:process-limit quirks) (gen/process-limit 20))))

(defn- whole-test-update
  "A jepsen.independent ConcurrentGenerator record `cg` whose updates reach a
  key's generator in the context they're given, the whole test's clients',
  as they did before 633fcf0; its operations unchanged."
  [cg]
  (when cg
    (reify gen/Generator
      (op [_ test ctx]
        (when-let [[op cg'] (gen/op cg test ctx)]
          [op (whole-test-update cg')]))
      (update [_ test ctx event]
        (if-let [thread->group (:thread->group cg)]
          (let [group (thread->group (gen/process->thread ctx (:process event)))]
            (whole-test-update
              (assoc cg :gens (update (:gens cg) group gen/update test ctx
                                      (update event :value val)))))
          ; Not yet asked for an op: no group has a generator to update.
          (whole-test-update cg))))))

(defn whole-test-concurrent-generator
  "jepsen.independent/concurrent-generator as it was before 633fcf0: a
  key's generator is updated in the whole test's clients' context, though
  op hands it its group's. The etcd mix's first generator's fourth quirk,
  so that generator runs here as it ran then (#98)."
  [n keys fgen]
  (gen/clients
    (whole-test-update
      (independent/->ConcurrentGenerator n fgen nil nil nil keys nil))))

(defn etcd-register-generator
  "The register workload's operations as jepsen-io/etcd's register test's
  runs draw them: over key groups of 2n threads, n the node count, each key
  limited to --per-key-limit (100) operations; the first n threads of the
  test read, every other thread mixes write and cas. --etcd-register-quirks
  picks other ways to draw it (etcd-register-key-generator)."
  [opts]
  (let [n      (count (:nodes opts))
        quirks (set (:etcd-register-quirks opts etcd-register-default-quirks))]
    ((if (:whole-test-update quirks)
       whole-test-concurrent-generator
       independent/concurrent-generator)
     (* 2 n)
     (range)
     (fn [_k] (etcd-register-key-generator opts quirks)))))

(defn swiftpaxos-register-generator
  "The register workload's operations as jepsen.swiftpaxos's register test
  draws them, the same generator over the same Jepsen: in each key's group
  of 2n threads, n read and the rest write, with no compare-and-set, which
  SwiftPaxos does not have. Each key's operations are limited as that test
  limits them. So TupleSky can run the reference's own workload beside it."
  [opts]
  (let [n (count (:nodes opts))]
    (independent/concurrent-generator
      (* 2 n)
      (range)
      (fn [_k]
        (->> (gen/reserve n lr/r lr/w)
             (gen/limit (* (+ (rand/double 0.1) 0.9)
                           (:per-key-limit opts 20)))
             (gen/process-limit 20))))))

(defn register-workload
  "Linearizable reads, writes and compare-and-set on independent
  registers, checked by Knossos. --register-mix etcd splits the client
  threads as etcd's register test does (see etcd-register-generator);
  --register-mix swiftpaxos draws reads and writes alone as the reference's
  test does (see swiftpaxos-register-generator)."
  [opts]
  (cond-> (assoc (lr/test {:nodes         (:nodes opts)
                           :model         (model/cas-register)
                           :per-key-limit (:per-key-limit opts)})
                 :client (client/client))
    (= :etcd (:register-mix opts))
    (assoc :generator (etcd-register-generator opts))

    (= :swiftpaxos (:register-mix opts))
    (assoc :generator (swiftpaxos-register-generator opts))))

(def workloads
  {:append   append-workload
   :wr       wr-workload
   :register register-workload
   ; Leases and their TTLs (jepsen.tuplesky.lease).
   :lease    lease/workload
   ; Watch replay and compaction (jepsen.tuplesky.watch).
   :watch    watch/workload
   ; Sessions, revoked and expired (jepsen.tuplesky.session).
   :session  session/workload
   ; A backup restored into a new cluster (jepsen.tuplesky.restore).
   :restore  restore/workload})

(def nemeses
  "Faults we know how to inject. :packet disrupts packets on top of the
  --wan profile (see jepsen.tuplesky.wan)."
  #{:kill :pause :partition :clock :packet})

(def all-nemeses
  "Combinations of faults test-all runs."
  [[]
   [:kill]
   [:pause]
   [:partition]
   [:clock]
   [:packet]
   [:kill :partition]
   [:pause :kill :partition :clock :packet]])

(defn parse-nemesis-spec
  "Parses a comma-separated list of faults; `none` is no faults."
  [spec]
  (if (= "none" spec)
    []
    (mapv keyword (str/split spec #","))))

(defn parse-partition-seconds
  "Parses LO-HI or SECS, then optionally /EVERY: how long each partition
  lasts, from LO to HI seconds at random (SECS: exactly), and the mean
  gap from a heal to the next partition (--nemesis-interval without it)."
  [spec]
  (let [[_ lo hi every] (re-matches #"(\d+(?:\.\d+)?)(?:-(\d+(?:\.\d+)?))?(?:/(\d+(?:\.\d+)?))?"
                                    spec)]
    (when lo
      (let [lo (parse-double lo)
            hi (if hi (parse-double hi) lo)]
        (cond-> {:seconds [lo hi]}
          every (assoc :every (parse-double every)))))))

(defn throttle
  "Staggers a generator to about rate operations a second; a rate of 0
  leaves it unthrottled, so each client issues its next operation as soon
  as the last completes, and the throughput is what the system sustains at
  that concurrency."
  [rate gen]
  (if (pos? rate)
    (gen/stagger (/ rate) gen)
    gen))

(defn test-name
  "The test's name, which names its store directory: the system, workload,
  faults, and the WAN profile when there is one."
  [system opts]
  (str system " " (name (:workload opts)) " "
       (if (seq (:nemesis opts))
         (str/join "," (map name (:nemesis opts)))
         "none")
       (when-let [w (:wan opts)]
         (str " wan-" (wan/label w)
              (when (= :local (:clients w)) "-local-clients")))))

(defn run-dir
  "Where the domain is provisioned on the control node. Absolute, and new
  for every test: each test provisions its own domain."
  []
  (.getCanonicalPath
    (io/file "store" "tuplesky-runs"
             (str (System/currentTimeMillis) "-" (rand-int 100000)))))

(defn shim-stats
  "The clients' shims' `coord-jepsen stats` lines, which each shim writes
  to its log in the test's run directory at the end of its input: each
  shim's last, summed key by key, as {key n} with :shims, how many
  reported. What a session's operations met once an attempt went
  unanswered (coord-jepsen's Stats): committed after all, unknown to the
  endpoint, or still unknown at the deadline."
  [test]
  (let [files (some->> (:run-dir test) io/file .listFiles
                       (filter #(re-matches #"shim-.*\.log" (.getName ^java.io.File %))))
        lines (keep (fn [f]
                      (->> (str/split-lines (slurp f))
                           (filter #(str/starts-with? % "coord-jepsen stats "))
                           last))
                    files)]
    (reduce (fn [m line]
              (merge-with + m (into {} (for [[_ k v] (re-seq #"(\w+)=(\d+)" line)]
                                         [(keyword k) (Long/parseLong v)]))))
            {:shims (count lines)}
            lines)))

(defn shim-stats-checker
  "Keeps shim-stats in the test's store as shim-stats.txt, `key=value`
  pairs on one line, for the run's summary. Always valid: it reads, it
  does not judge."
  []
  (reify checker/Checker
    (check [_ test _ _]
      (let [s (shim-stats test)]
        (when (pos? (:shims s))
          (spit (store/path! test "shim-stats.txt")
                (str (str/join " " (for [[k v] (sort-by key s)] (str (name k) "=" v))) "\n")))
        (assoc s :valid? true)))))

(defn transfer-seconds
  "How long the clients run after leadership moves to the last-recovered
  voter: --transfer-seconds, or else 10 in a run that takes a voter down or
  cuts one off, and 0 (no transfer) in one that does not, which measures
  throughput and has nobody recovered."
  [opts]
  (or (:transfer-seconds opts)
      (if (or (seq (:nemesis opts))
              (pos? (:lag-follower opts 0))
              (pos? (:wipe-leader opts 0))
              (:fill-disk opts))
        10
        0)))

(defn tuplesky-test
  "Constructs a test from parsed CLI options."
  [opts]
  (let [opts          (update opts :wan wan/with-clients (:wan-clients opts))
        workload-name (:workload opts)
        workload      ((workloads workload-name) opts)
        db            (db/db)
        ; Kill/start and pause/resume on their own schedules, so a start
        ; follows every kill within one interval (see jepsen.tuplesky.nemesis).
        nemesis       (tn/nemesis-package
                        {:db        db
                         :nodes     (:nodes opts)
                         :faults    (:nemesis opts)
                         :partition {:targets (case (:partition-targets opts)
                                                :one      [:one]
                                                :follower [:follower]
                                                [:one :majority :majorities-ring])
                                     :seconds (:seconds (:partition-seconds opts))
                                     :every   (:every (:partition-seconds opts))
                                     :live    db/running-nodes}
                         :pause     {:targets [:one :majority]}
                         :kill      {:targets (case (:kill-targets opts)
                                                    :leader [:primaries]
                                                    [:one :majority :all])}
                         :wan       (:wan opts)
                         :hold-peers {:seconds (:hold-peer-links opts)
                                      :port    (:peer-port opts)}
                         :interval  (:nemesis-interval opts)
                         :extra     [(db/late-activation-package
                                       (:activate-after opts))
                                     (barrier/package (:barrier-seconds opts))
                                     (transfer/package (:barrier-seconds opts))
                                     (barrier/lag-package (:lag-follower opts))
                                     (barrier/wipe-package (:wipe-leader opts))
                                     (disk/package (:fill-disk opts))
                                     (:nemesis-package workload)]})
        late          (:activate-after opts)
        wrap          (:wrap-generator workload identity)
        gen           (->> (:generator workload)
                           (throttle (:rate opts))
                           ; The peer plane's hold, if any, from the
                           ; workload's start; the faults after it.
                           (gen/nemesis (gen/any
                                          ; --lag-follower's kill, early
                                          ; in the workload: the follower
                                          ; stays down until the final
                                          ; reads are done.
                                          (when (pos? (:lag-follower opts 0))
                                            (tn/at 10 {:type :info :f :lag-kill}))
                                          ; --wipe-leader's wipe: the
                                          ; leader killed and its store
                                          ; deleted, for good.
                                          (when (pos? (:wipe-leader opts 0))
                                            (tn/at (:wipe-leader opts)
                                                   {:type :info :f :wipe-leader}))
                                          ; --fill-disk's fill, and its
                                          ; cleanup and restart HOLD
                                          ; seconds later.
                                          (when-let [{:keys [at hold]} (:fill-disk opts)]
                                            (gen/any
                                              (tn/at at {:type :info :f :fill-disk})
                                              (tn/at (+ at hold) {:type :info :f :clear-disk})))
                                          ; What the workload has the
                                          ; nemesis do of its own.
                                          (:nemesis-generator workload)
                                          (gen/phases (tn/hold-peers-generator
                                                        (:hold-peer-links opts))
                                                      (gen/sleep 5)
                                                      (:generator nemesis))
                                          ; --activate-after's features,
                                          ; under load and the faults.
                                          ; Asked again every
                                          ; db/late-retry-secs until every
                                          ; voter holds them (a voter down
                                          ; defers an attempt).
                                          (when (seq (:features late))
                                            (apply gen/any
                                                   (for [i (range db/late-attempts)]
                                                     (tn/at (+ (:secs late) (* i db/late-retry-secs))
                                                            {:type  :info
                                                             :f     :activate
                                                             :value (:features late)}))))))
                           (gen/time-limit (:time-limit opts)))
        gen           (gen/phases
                        gen
                        (gen/log "Healing cluster")
                        (gen/nemesis (:final-generator nemesis))
                        ; A killed peer is noticed only at the transport's
                        ; idle timeout (30 s), and a restarted one may
                        ; rejoin that late again.
                        (gen/log "Waiting for recovery")
                        (gen/sleep (:recovery-time opts))
                        (gen/clients (:final-generator workload))
                        ; --lag-follower: with no client running, the
                        ; killed follower starts cut off from every other
                        ; node, then is healed; only catch-up brings it
                        ; back, which the barrier then checks.
                        (when (pos? (:lag-follower opts 0))
                          (gen/phases
                            (gen/log "Starting the lagging follower, cut off")
                            (gen/nemesis {:type :info :f :lag-start-cut})
                            (gen/sleep (:lag-follower opts))
                            (gen/nemesis {:type :info :f :lag-heal})))
                        ; The clients have stopped: every voter must now
                        ; reach the highest executed position within
                        ; --barrier-seconds (jepsen.tuplesky.barrier).
                        (when (pos? (:barrier-seconds opts 0))
                          (gen/phases
                            (gen/log "Barrier: waiting for every voter")
                            (gen/nemesis {:type :info :f :barrier})
                            ; Then the voters' states compared, and
                            ; leadership moved to the last-recovered voter
                            ; with operations through it
                            ; (jepsen.tuplesky.transfer). A generator of
                            ; its own: the workload's may be a lazy seq,
                            ; and holding its head until here would keep
                            ; every operation the run drew in memory.
                            (transfer/phases (transfer-seconds opts)
                                             (throttle (:rate opts)
                                                       ; A workload whose
                                                       ; operations fresh-keys
                                                       ; can't move has its own.
                                                       (or (:late-generator workload)
                                                           (gen/map transfer/fresh-keys
                                                                    (:generator ((workloads workload-name) opts))))))))
                        ; What the workload does once nothing more is asked
                        ; of the cluster.
                        (when-let [epilogue (:epilogue workload)]
                          (epilogue (partial throttle (:rate opts)))))]
    (merge tests/noop-test
           opts
           {:name            (test-name "tuplesky" opts)
            :pure-generators true
            :os              debian/os
            :db              db
            :run-dir         (run-dir)
            :key-prefix      (str "jepsen/" (System/currentTimeMillis) "/")
            :client          (:client workload)
            :nemesis         (:nemesis nemesis)
            :generator       (wrap gen)
            :checker         (checker/compose
                               {:perf       (checker/perf
                                              {:nemeses (:perf nemesis)})
                                :clock      (checker/clock-plot)
                                :stats      (checker/stats)
                                :exceptions (checker/unhandled-exceptions)
                                ; A voter that panics stops serving; that
                                ; is a finding even when the history is
                                ; clean.
                                :crash      (checker/log-file-pattern
                                              #"panicked at" "coordd.log")
                                :shims      (shim-stats-checker)
                                :recovered-leader
                                (transfer/recovered-leader-checker)
                                :workload   (:checker workload)})})))

(def cli-opts
  "Command line options."
  [[nil "--bin-dir DIR" "Directory holding coordd, coord-harness and coord-jepsen built for the nodes' and this machine's platform (for instance a TupleSky checkout's target/release)."
    :default "../../tuplesky/target/release"
    :parse-fn #(.getCanonicalPath (io/file %))]

   [nil "--api-port PORT" "UDP port of each voter's API plane."
    :default 7001
    :parse-fn parse-long]

   [nil "--peer-port PORT" "UDP port of each voter's peer plane."
    :default 7002
    :parse-fn parse-long]

   [nil "--attempt-ms MS" "How long one shim attempt waits for an answer."
    :default 2000
    :parse-fn parse-long]

   [nil "--budget-ms MS" "How long one operation may take, attempts, reconnects and resolution included, before it is :info."
    :default 10000
    :parse-fn parse-long]

   [nil "--connect-ms MS" "How long opening a shim session may take."
    :default 10000
    :parse-fn parse-long]

   [nil "--nemesis FAULTS" "Comma-separated faults (kill, pause, partition, clock, packet), or none."
    :default []
    :parse-fn parse-nemesis-spec
    :validate [(partial every? nemeses) (cli/one-of nemeses)]]

   [nil "--nemesis-interval SECONDS" "Roughly how long between nemesis operations for each class of fault."
    :default 30
    :parse-fn read-string
    :validate [pos? "Must be positive"]]

   [nil "--kill-targets TARGETS" "Which voters a kill takes: any (one, a majority or all, at random) or leader (the voter leading the highest ballot, from the voters' logs)."
    :default :any
    :parse-fn keyword
    :validate [#{:any :leader} "Must be any or leader"]]

   [nil "--partition-targets TARGETS" "Whom a partition cuts off: any (one node, a majority or a ring of majorities, at random), one (one node), or follower (one voter that does not lead the highest ballot, from the voters' logs, cut off from every other node)."
    :default :any
    :parse-fn keyword
    :validate [#{:any :one :follower} "Must be any, one or follower"]]

   [nil "--partition-seconds LO-HI[/EVERY]" "How long each partition lasts before it heals, LO to HI seconds at random (or SECS), and the next one starts up to twice EVERY seconds after the heal (twice --nemesis-interval without it), such as 5-10/60. Without this a partition starts and heals on the nemesis' interval."
    :parse-fn parse-partition-seconds
    :validate [(fn [{[lo hi] :seconds every :every}]
                 (and lo (pos? lo) (<= lo hi) (or (nil? every) (pos? every))))
               "Must be LO-HI or SECS, then optionally /EVERY: positive seconds with LO at most HI"]]

   [nil "--recovery-time SECONDS" "How long to wait after healing before the final reads."
    :default 60
    :parse-fn read-string
    :validate [(complement neg?) "Must not be negative"]]

   [nil "--lag-follower SECONDS" "The no-traffic cell (#312 finding 3): kill one follower 10 s into the workload and leave it down; after the final reads, with no client running, start it cut off from every other node for SECONDS, then heal, and let the barrier check it catches up. Meant with --nemesis none, whose final heal restarts no node. 0 for none."
    :default 0
    :parse-fn parse-long
    :validate [(complement neg?) "Must not be negative"]]

   [nil "--wipe-leader SECONDS" "The wipe cell (#313 T9, task-d121's lost holder): SECONDS into the workload, kill the voter leading the highest ballot and delete its store (state and journal), and leave it down for good; no later start brings it back. The voters left must elect and serve, and the barrier holds them, not the wiped voter, to the highest position. Meant with --nemesis none, or faults that never take down a majority of the voters left. 0 for none."
    :default 0
    :parse-fn parse-long
    :validate [(complement neg?) "Must not be negative"]]

   [nil "--fill-disk SECS:HOLD" "The disk-full cell: SECS into the workload, fill the filesystem under the voter leading the highest ballot until a write fails (ENOSPC); HOLD seconds later delete the fill and restart that voter, as an operator cleaning up would. The barrier then holds it with the others to the highest position. The store must be on a tmpfs of at most 8 GiB (docker/up.sh --tmpfs /opt:rw,exec,size=2g); on any other filesystem the fill is refused. Meant with --nemesis none, and SECS plus HOLD within the time limit."
    :parse-fn disk/parse-spec
    :validate [some? "Must be SECS:HOLD, both positive whole seconds"]]

   [nil "--barrier-seconds SECONDS" "After the final reads, with the clients stopped, how long every voter has to reach the highest executed position any voter reports (barrier.txt in the store; jepsen.tuplesky.barrier). 0 for no barrier."
    :default 60
    :parse-fn parse-long
    :validate [(complement neg?) "Must not be negative"]]

   [nil "--transfer-seconds SECONDS" "After the barrier, move leadership to the voter that recovered last (SIGUSR1, as an operator would) and run the workload on fresh keys for this long through it, then compare every voter's state digest again (jepsen.tuplesky.transfer). 0 for no transfer; without this, 10 in a run with faults and 0 in one without. Needs the barrier; with --barrier-seconds 0 there is none."
    :parse-fn parse-long
    :validate [(complement neg?) "Must not be negative"]]

   [nil "--key-count N" "Keys in play at once in the append and wr workloads (Elle's key-count): each key retires after its share of writes and a fresh one takes its place."
    :default 3
    :parse-fn parse-long
    :validate [pos? "Must be positive"]]

   [nil "--key-dist DIST" "How the append and wr workloads pick among the keys in play: exponential (Elle's default: each key twice as likely as the one before, so a few stay hot whatever the key count) or uniform."
    :default :exponential
    :parse-fn keyword
    :validate [#{:exponential :uniform} "Must be exponential or uniform"]]

   [nil "--read-ratio FRACTION" "The share of the wr workload's transactions made read-only; its other transactions mix reads and writes half each, so 0.6 makes about 80% of operations reads. 0 for Elle's mix."
    :default 0
    :parse-fn read-string
    :validate [#(and (number? %) (<= 0 % 1)) "Must be a number from 0 to 1"]]

   [nil "--hold-peer-links SECONDS" "Drop every voter's inbound peer-plane traffic for this long from the workload's start, while the clients run and the collectors still reach every voter: a leader's first proposals and the voters' votes wait (task-d67's start-up row). 0 for none."
    :default 0
    :parse-fn read-string
    :validate [#(and (number? %) (not (neg? %))) "Must be a number, 0 or more"]]

   [nil "--per-key-limit N" "Roughly how many operations each register gets, in the register workload."
    :default 100
    :parse-fn parse-long
    :validate [pos? "Must be positive"]]

   [nil "--register-mix MIX" "How the register workload splits its client threads: jepsen (Jepsen's register test: n readers in each key's group of 2n, the rest mixing write, cas, cas) or etcd (jepsen-io/etcd's register test as its runs split them: the first n threads read, every other mixes write and cas), or swiftpaxos (jepsen.swiftpaxos's register test: n readers in each key's group of 2n, the rest writing, no cas)."
    :default :jepsen
    :parse-fn keyword
    :validate [#{:jepsen :etcd :swiftpaxos} "Must be jepsen, etcd or swiftpaxos"]]

   [nil "--etcd-register-quirks LIST" "With --register-mix etcd: how to draw it, as a comma-separated list of the etcd mix's first generator's differences from jepsen-io/etcd's own expression (on-threads, process-limit, jitter, whole-test-update; all four are the generator through 2057754 as it ran on the Jepsen of its day). The default, on-threads, is etcd's runs' own split; none is etcd's literal expression, whose reader split on this Jepsen depends on timing."
    :default etcd-register-default-quirks
    :default-desc "on-threads"
    :parse-fn (fn [s] (if (#{"" "none"} s)
                        #{}
                        (set (map keyword (str/split s #",")))))
    :validate [#(every? etcd-register-quirks %) "Must be none, or some of on-threads, process-limit, jitter, whole-test-update"]]

   ["-r" "--rate HZ" "Approximate number of requests per second, or 0 for as many as the clients can issue (a throughput test)."
    :default 20
    :parse-fn read-string
    :validate [#(and (number? %) (not (neg? %))) "Must be a number, 0 or more"]]

   [nil "--wan PROFILE" "The network between the nodes: none, regions (three regions, 33 to 65 ms apart one way), regions:AB/AC/BC (three regions with those round trips in ms), or a one-way delay in milliseconds between every two nodes; +lossPERCENT and +jitterPERCENT after add standing loss and jitter between the nodes, such as regions:70/80/140+loss1. See jepsen.tuplesky.wan."
    :default nil
    :parse-fn wan/parse-spec]

   [nil "--wan-clients WHERE" "Where the clients sit under --wan: first (beside the first node, as a control node on real hosts sits in one region; the default) or local (beside each node they talk to)."
    :default nil
    :parse-fn wan/parse-clients]

   [nil "--activate FEATURES" "Replicated features to activate once every voter is submittable, before the nemesis and the workload, comma-separated in order, such as early-proposal,release-at-execution (task-d99), through coordctl from --bin-dir on each node's admin socket; a voter without one (a build before task-d99) is left as it is. The test fails if they are not held within a minute."
    :default nil
    :parse-fn (fn [s] (vec (remove str/blank? (str/split s #","))))]

   [nil "--activate-after SECS:FEATURES" "Replicated features to activate under load: SECS seconds into the workload, with the nemesis running, comma-separated in order, such as 60:answer-on-release. Every node asks through coordctl, as --activate does at setup, and has a minute; a node that doesn't hold them then (paused or cut off) is recorded in the operation, not failed, and the activation is asked again every 20 s, up to 10 times, until every voter holds them; an attempt while a voter is down is deferred at once. Needs a build with an admin socket (task-d99)."
    :default nil
    :parse-fn (fn [s]
                (let [[_ secs features] (re-find #"^(\d+(?:\.\d+)?):(.+)$" s)]
                  (when secs
                    {:secs     (read-string secs)
                     :features (vec (remove str/blank? (str/split features #",")))})))
    :validate [#(seq (:features %)) "Must be SECS:FEATURES, such as 60:answer-on-release"]]

   [nil "--featureless-genesis" "Provision the control: a genesis that names no replicated feature (COORD_HARNESS_FEATURELESS_GENESIS, task-d121 C5c), where alpha's names release-at-execution and decided-nothing. The test fails at setup if the harness provisions a genesis that names any. Either way, every voter must start with exactly the features its genesis names, before --activate; each voter's status then is kept in features-genesis.txt."
    :default false]

   [nil "--voter-workers N" "Tokio worker threads per voter (TOKIO_WORKER_THREADS); unset for tokio's default of one per host core. Voters that share a host share its cores."
    :default nil
    :parse-fn parse-long
    :validate [pos? "Must be positive"]]

   [nil "--voter-env NAME=VALUE" "An environment variable every voter starts with, such as COORDD_PEER_STREAM_FRAMES=1; repeat for more."
    :default {}
    :parse-fn (fn [s]
                (let [[k v] (str/split s #"=" 2)]
                  [k (or v "")]))
    :validate [(fn [[k _]] (re-matches #"[A-Za-z_][A-Za-z0-9_]*" k)) "Must be NAME=VALUE"]
    :assoc-fn (fn [m k [n v]] (assoc-in m [k n] v))]

   ["-w" "--workload NAME" "What workload to run."
    :default :append
    :parse-fn keyword
    :validate [workloads (cli/one-of workloads)]]])

(defn all-tests
  "Every workload against every fault combination, unless the CLI names
  one."
  [opts]
  (let [ws   (if-let [w (:workload opts)] [w] (keys workloads))
        ; An explicit `none` parses to [], which is a choice: only an
        ; absent option means every combination.
        nems (if (nil? (:nemesis opts)) all-nemeses [(:nemesis opts)])]
    (for [n nems, w ws, _ (range (:test-count opts))]
      (tuplesky-test (assoc opts :nemesis n :workload w)))))

(defn -main
  [& args]
  (cli/run! (merge (cli/single-test-cmd {:test-fn  tuplesky-test
                                         :opt-spec cli-opts})
                   ; Without these defaults, test-all can tell an
                   ; absent --workload or --nemesis from a chosen one.
                   (cli/test-all-cmd {:tests-fn all-tests
                                      :opt-spec (cli/without-defaults-for
                                                  [:workload :nemesis]
                                                  cli-opts)})
                   (cli/serve-cmd))
            args))
