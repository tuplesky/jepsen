(ns jepsen.tuplesky.transfer
  "What follows the barrier at the end of a run (TupleSky #390 row A,
  #312 A): every voter's state compared by digest, and leadership moved to
  the voter that recovered last, with operations run through it.

  The barrier shows every voter at one executed position. A position says
  how many commands a voter executed, not what they left behind, so
  :digests asks each voter for the digest of its replicated state
  (`coordctl state digest`, TupleSky task-d152) and compares the answers
  given at one position. Two digests at one position are two states: the
  run is invalid whatever its clients saw. Digests at different positions
  say nothing about each other, so voters still moving are asked again
  until all answer at one position, within the barrier's bound.

  :transfer then moves leadership to the voter that recovered last, as an
  operator would (SIGUSR1 asks a voter to campaign), and the clients run a
  short stretch of the workload on keys the run has not used. A voter that
  caught up well enough to follow may still not be fit to lead. No other
  voter may lead that ballot's number or a later one before those operations
  end, or nothing shows who served them. The digests are compared once more after it. `digests-barrier.txt`, `transfer.txt`
  and `digests-transfer.txt` in the store keep what each saw, `key=value`
  lines as barrier.txt's, and `checker` judges them.

  A build without the digest request (a pair's base) is :unsupported and
  isn't judged on it. Any other check that was asked for and gave no result
  fails the run (:check-did-not-run)."
  (:require [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.tools.logging :refer [info warn]]
            [jepsen [checker :as checker]
                    [control :as c]
                    [generator :as gen]
                    [independent :as independent]
                    [nemesis :as n]
                    [store :as store]
                    [util :refer [meh]]]
            [jepsen.control.util :as cu]
            [jepsen.tuplesky.db :as db]))

(def poll-ms
  "How long between two rounds of digests, or two looks for the new leader."
  1000)

(def ask-again-ms
  "How long a voter asked to campaign has to lead before it is asked again:
  longer than the 16 s coordd lets a campaign run (election.rs's CEILING),
  since a second request throws away what the first has collected."
  20000)

(def transfer-bound-s
  "How long the voter asked has to lead."
  60)

;; The end of the measured run

(def end-of-run
  "The line each voter's log gets before the first digest. What a voter does
  from here on is this namespace's doing, so jepsen_summary.py takes no
  cost, leadership or role from after it."
  "jepsen.tuplesky: end of the measured run")

(defn mark!
  "Appends end-of-run to this node's voter's log."
  [test node]
  (meh (c/su (c/exec :bash :-c (str "echo '" end-of-run "' >> "
                                    (db/logfile (db/voter test node)))))))

;; Digests

(defn parse-digest
  "A voter's `[exit text]` from `coordctl state digest` as {:position p
  :revision r :root hex}; {:unsupported true} where the build's coordctl or
  coordd has no such request; else {:error text}."
  [[exit text]]
  (let [text (str/trim (or text ""))
        [_ position revision root]
        (re-find #"(?m)^position (\d+) revision (\d+) .*\broot ([0-9a-f]{64})$" text)]
    (cond
      (and (= 0 exit) root)
      {:position (parse-long position), :revision (parse-long revision), :root root}

      (re-find #"unrecognized subcommand|expected `feature activate" text)
      {:unsupported true}

      :else
      {:error (if (str/blank? text) (str "exit " exit) text)})))

(defn ask-digest!
  "What this node's voter answers. `coordctl` waits 70 s for a voter that
  reads its whole state; a paused or dead one is given up on after 75."
  [test node]
  (let [socket (db/admin-socket (db/voter test node))
        out    (meh (c/su (c/exec :bash :-c
                                  (str "timeout 75 " db/coordctl " state --socket " socket
                                       " digest 2>&1; echo \"exit=$?\""))))
        [_ text code] (when (string? out)
                        (re-find #"(?s)^(.*?)\n?exit=(\d+)$" out))]
    (if code
      (parse-digest [(parse-long code) text])
      {:error "the node did not answer"})))

(defn digest!
  "This node's voter's digest; :unsupported from a build without a coordctl
  to ask with, which db's setup then uploaded to no node."
  [test node]
  (if (.exists (io/file (str (:bin-dir test) "/coordctl")))
    (ask-digest! test node)
    {:unsupported true}))

(defn step
  "Folds one round of answers into the state: each voter's latest answer
  (:latest), and every root seen at each position over all rounds (:roots,
  position to root to the voters that gave it), so two voters that passed
  one position in different rounds are still compared there."
  [state answers]
  (reduce-kv (fn [state node {:keys [position root] :as answer}]
               (cond-> (assoc-in state [:latest node] answer)
                 root (update-in [:roots position root] (fnil conj (sorted-set)) node)))
             state
             answers))

(defn differing
  "The positions at which voters gave more than one root, with who gave
  which; nil when there is none."
  [{:keys [roots]}]
  (not-empty (into (sorted-map) (filter #(< 1 (count (val %)))) roots)))

(defn verdict
  "What the state shows of `nodes`: :differ (two roots at one position, in
  any round), :unsupported (no voter's build has the digest), :agree (every
  voter's latest is one position and one root), or :apart. The voters run
  one build, so one that lacks the digest beside one that doesn't is
  :apart, not a reason to compare nobody."
  [state nodes]
  (let [latest (map #(get-in state [:latest %]) nodes)]
    (cond
      (differing state)                   :differ
      (and (seq latest)
           (every? :unsupported latest))  :unsupported
      (and (seq latest)
           (every? :root latest)
           (apply = (map (juxt :position :root) latest))) :agree
      :else                               :apart)))

(defn render-digests
  "digests-<at>.txt: the result line, then a line per voter, then one per
  position whose roots differ."
  [{:keys [at result bound-s waited-s leader]} state nodes]
  (str/join
    (concat
      [(str "result=" (name result) " at=" (name at) " bound_s=" bound-s
            " waited_s=" (format "%.1f" (double waited-s))
            " leader=" (or leader "-") "\n")]
      (for [node nodes
            :let [{:keys [position revision root unsupported error]}
                  (get-in state [:latest node])]]
        (str "node=" node " position=" (or position "-") " revision=" (or revision "-")
             " root=" (or root "-")
             (when-not root
               (str " why=" (cond unsupported "unsupported"
                                  error (str/replace error #"\s+" "_")
                                  :else "not-asked")))
             "\n"))
      (for [[position roots] (differing state)
            [root voters]    (sort-by key roots)]
        (str "differs_at=" position " root=" root " voters=" (str/join "," voters) "\n")))))

(defn standing
  "The nodes whose voter the run has not wiped."
  [test]
  (vec (remove (db/wiped test) (:nodes test))))

;; Who leads

(defn parse-led
  "The highest ballot in a voter's `this voter leads ballot N` lines, from
  grep's output and an `exit=` line with its status: :none where grep read
  the log and found no such line (1), :unread where it didn't read it."
  [out]
  (let [[_ text code] (when (string? out)
                        (re-find #"(?s)^(.*?)\n?exit=(\d+)\s*$" out))
        led (map parse-long (map second (re-seq #"(?m)^this voter leads ballot (\d+)$" (or text ""))))]
    (cond
      (and (= "0" code) (seq led)) (reduce max led)
      (= "1" code)                 :none
      :else                        :unread)))

(defn led-ballot!
  "parse-led of this node's voter's log, over all its boots."
  [test node]
  (parse-led (meh (c/su (c/exec :bash :-c
                                (str "grep -oE '^this voter leads ballot [0-9]+' "
                                     (db/logfile (db/voter test node)) "; echo \"exit=$?\""))))))

(defn all-led
  "`answers` (node to parse-led's) without the voters that led none; nil
  when any log was not read, since that voter may be the one that led last."
  [answers]
  (when-not (some #{:unread} (vals answers))
    (into {} (filter (comp number? val)) answers)))

(defn led-ballots
  "The highest ballot each of `nodes` says it led; no entry for one that led
  none, and nil when a node's log could not be read."
  [test nodes]
  (all-led (c/on-nodes test nodes led-ballot!)))

(defn compare!
  "Asks every standing voter for its digest until all answer at one
  position, two states show at one position, or `bound-s` has passed;
  writes digests-<at>.txt and returns the result. The first of a run marks
  the end of what was measured in every log. The one after the transfer
  first reads the ballots led, :led, for judge to see who served the
  operations just ended."
  [test at bound-s]
  (let [nodes   (standing test)
        _       (when (= :barrier at) (c/on-nodes test nodes mark!))
        led     (when (= :transfer at) (led-ballots test nodes))
        started (System/nanoTime)
        waited  #(/ (- (System/nanoTime) started) 1e9)]
    (loop [state {}]
      (let [state  (step state (c/on-nodes test nodes digest!))
            result (verdict state nodes)]
        (if (or (not= :apart result) (>= (waited) bound-s))
          (let [head {:at at :result result :bound-s bound-s :waited-s (waited)
                      :leader (let [l (meh (db/led-node test))] (when (string? l) l))}
                text (render-digests head state nodes)]
            (spit (store/path! test (str "digests-" (name at) ".txt")) text)
            (if (= :agree result)
              (info "Digests:" (str/trim (first (str/split-lines text))))
              (warn "Digests:\n" text))
            (cond-> {:at at :result result :leader (:leader head)
                     :position (:position (get-in state [:latest (first nodes)]))}
              led (assoc :led led)))
          (do (Thread/sleep poll-ms)
              (recur state)))))))

;; The transfer

(defn parse-recovery
  "A node's `<boots> <pidfile mtime> <catch-up lines>` answer as {:boots b
  :started s :caught-up n}."
  [text]
  (let [[boots started caught-up] (str/split (str/trim (or text "")) #"\s+")]
    {:boots     (or (some-> boots parse-long) 0)
     :started   (or (some-> started parse-double) 0.0)
     :caught-up (or (some-> caught-up parse-long) 0)}))

(defn recovery
  "How often this node's voter booted, when last, and how often its log says
  it was catching up from a peer's executed history. A boot is coordd's own
  first line: Jepsen logs a start for a voter it finds running, too."
  [test node]
  (let [n (db/voter test node)]
    (parse-recovery
      (let [out (meh (c/su (c/exec :bash :-c
                                   (str "l=" (db/logfile n) "; "
                                        "b=$(grep -c '^coordd domain=' $l); "
                                        "s=$(stat -c %.6Y " (db/pidfile n) "); "
                                        "u=$(grep -c 'catching up from a peer' $l); "
                                        "echo ${b:-0} ${s:-0} ${u:-0}"))))]
        (when (string? out) out)))))

(defn last-recovered
  "The voter to lead next, of `recoveries` (node to parse-recovery's), and
  why: the one restarted last; with none restarted (partitions, pauses),
  one that caught up from a peer, the one whose log says so most often (it
  says so at a boot's first page and then every 64, not when, so this is
  not always the last of them); with none of those either, any. The present leader is never picked, so leadership always moves. Nil
  with nobody else."
  [recoveries leader]
  (let [others    (sort-by key (dissoc recoveries leader))
        restarted (filter #(< 1 (:boots (val %))) others)
        caught-up (filter #(pos? (:caught-up (val %))) others)]
    (cond
      (seq restarted) {:node (key (apply max-key (comp :started val) restarted)) :why :restarted-last}
      (seq caught-up) {:node (key (apply max-key (comp :caught-up val) caught-up)) :why :caught-up}
      (seq others)    {:node (key (first others)) :why :none-recovered})))

(defn render-transfer
  "transfer.txt: one line."
  [{:keys [result target why from before after waited-s]}]
  (str "result=" (name result) " target=" (or target "-") " why=" (if why (name why) "-")
       " from=" (or from "-") " ballot_before=" (or before "-") " ballot_after=" (or after "-")
       " waited_s=" (format "%.1f" (double (or waited-s 0))) "\n"))

(defn ask!
  "Asks this node's voter to campaign, as an operator does (task-d01)."
  [_ _]
  (c/su (cu/signal! "coordd" "USR1")))

(defn transfer!
  "Moves leadership to the last-recovered voter, and waits until it leads a
  ballot above every one led before. Writes transfer.txt and returns what
  happened."
  [test bound-s]
  (let [nodes  (standing test)
        led    (led-ballots test nodes)
        ; Without every log, neither who leads nor above what ballot the
        ; lead must move is known. The op ends without a result, which
        ; judge fails.
        _      (when (nil? led)
                 (throw (ex-info "a voter's log could not be read for the ballots it led" {:nodes nodes})))
        before (when (seq led) (reduce max (vals led)))
        ; One number led by two voters is ordered by their ids.
        from   (when before
                 (key (last (sort-by (fn [[node ballot]] [ballot (db/voter test node)]) led))))
        {:keys [node why]} (last-recovered (c/on-nodes test nodes recovery) from)
        base   {:target node :why why :from from :before before}
        done   (if-not node
                 (assoc base :result :no-target)
                 (let [started (System/nanoTime)
                       waited  #(/ (- (System/nanoTime) started) 1e9)
                       ask     #(c/on-nodes test [node] ask!)]
                   (info "Transfer: asking" node "to lead (" why "), after" from "at ballot" before)
                   (ask)
                   (loop [asked (System/nanoTime)]
                     (let [after (get (led-ballots test [node]) node)]
                       (cond
                         (and after (< (or before -1) after))
                         (assoc base :result :moved :after after :waited-s (waited))

                         (>= (waited) bound-s)
                         (assoc base :result :not-moved :waited-s (waited))

                         :else
                         (let [again? (>= (/ (- (System/nanoTime) asked) 1e6) ask-again-ms)]
                           (when again? (ask))
                           (Thread/sleep poll-ms)
                           (recur (if again? (System/nanoTime) asked))))))))]
    (spit (store/path! test "transfer.txt") (render-transfer done))
    (info "Transfer:" (str/trim (render-transfer done)))
    done))

(defrecord Transfer [bound-s]
  n/Reflection
  (fs [_] #{:digests :transfer})

  n/Nemesis
  (setup! [this _] this)
  (invoke! [_ test op]
    (assoc op :value (case (:f op)
                       :digests  (compare! test (:value op) bound-s)
                       :transfer (transfer! test transfer-bound-s))))
  (teardown! [_ _]))

(defn package
  "The nemesis of :digests and :transfer, for tuplesky-test; nil when
  `bound-s`, the barrier's, is zero or unset (no barrier to follow)."
  [bound-s]
  (when (and bound-s (pos? bound-s))
    {:nemesis (Transfer. bound-s)
     :perf    #{{:name  "transfer"
                 :fs    #{:digests :transfer}
                 :color "#A8C8A8"}}}))

;; The operations after it

(def key-offset
  "Added to each integer key the workload draws after the transfer: a
  workload's generator starts again at key 0, and its keys must be fresh
  (Elle needs a key's writes unique, Knossos a register's start known)."
  1000000000)

(defn fresh-keys
  "An operation of the append, wr or register workload, on keys offset by
  key-offset: a transaction's [f k v] each, or a register's [k v] tuple."
  [op]
  (update op :value
          (fn [v]
            (if (independent/tuple? v)
              (independent/tuple (+ key-offset (key v)) (val v))
              (mapv (fn [[f k x]] [f (+ key-offset k) x]) v)))))

(defn late-key?
  "Whether a key is one that a workload drew after the transfer. The final
  reads come before it, so nothing read such a key at the end."
  [k]
  (<= key-offset k))

(defn phases
  "The end of a run after its barrier: the digests at the barrier, then,
  with `secs` of operations asked for, the transfer, those operations drawn
  from `client-gen`, which must use keys no earlier one did, and the
  digests again."
  [secs client-gen]
  (gen/phases
    (gen/log "Digests: comparing every voter's state")
    (gen/nemesis {:type :info :f :digests :value :barrier})
    (when (pos? secs)
      (gen/phases
        (gen/log "Transfer: moving leadership to the last-recovered voter")
        (gen/nemesis {:type :info :f :transfer})
        (gen/clients (gen/time-limit secs client-gen))
        (gen/log "Digests: comparing every voter's state after the transfer")
        (gen/nemesis {:type :info :f :digests :value :transfer})))))

(defn taken-by
  "Of `led` (node to the highest ballot it led, read when the operations
  after the transfer had ended), the voter other than the transfer's target
  that led the highest ballot at or above the target's, as {:node n :ballot
  b}; nil when there is none. Then no other voter can have ordered anything
  since the target took the lead, so what was served after it was served
  under the target. The same number counts: ballots of one number are
  ordered by their voters' ids, so another voter's may be the later one, and
  nobody had led that number when the target was asked."
  [{:keys [target after]} led]
  (when-let [later (seq (filter (fn [[node ballot]] (and (not= node target) (<= after ballot))) led))]
    (let [[node ballot] (apply max-key val later)]
      {:node node :ballot ballot})))

(defn judge
  "The history's :digests and :transfer results, how the operations after
  the transfer ended, and whether they pass: each check that was asked for
  gave a result, no two states at one position, every voter at one
  position, leadership moved, and the voter it moved to kept it while the
  clients ran and served an operation. A run whose lead went on to another
  voter fails (:lead-not-kept): its operations may all be the other's, and
  nothing disturbs the cluster by then, so the lead had no reason to go. A
  run that never got to them passes (the barrier and the workload's own
  checker judge it); a build without the digest request isn't judged on it."
  [history]
  (let [ops      (fn [f] (filter #(and (= :nemesis (:process %)) (= f (:f %))) history))
        done     (fn [f] (filter map? (map :value (ops f))))
        ; Each request is an op without a result and then one with; the
        ; interpreter completes one that threw with the request's value.
        lost?    (fn [f] (let [values (map :value (ops f))]
                           (> (count (remove map? values)) (count (filter map? values)))))
        digests  (vec (done :digests))
        transfer (first (done :transfer))
        after    (->> history
                      (drop-while #(not (and (= :nemesis (:process %)) (= :transfer (:f %))
                                             (map? (:value %)))))
                      (filter #(and (integer? (:process %)) (not= :invoke (:type %))))
                      (map :type)
                      frequencies)
        moved?   (= :moved (:result transfer))
        led      (some :led digests)
        taken    (when moved? (taken-by transfer led))
        errors   (cond-> []
                   (or (lost? :digests) (lost? :transfer) (and moved? (nil? led)))
                   (conj :check-did-not-run)
                   (some #(= :differ (:result %)) digests)
                   (conj :states-differ)
                   (some #(= :apart (:result %)) digests)
                   (conj :voters-apart)
                   (and transfer (not= :moved (:result transfer)))
                   (conj :leadership-not-moved)
                   taken
                   (conj :lead-not-kept)
                   (and moved? (zero? (:ok after 0)))
                   (conj :nothing-served-after-the-transfer))]
    {:valid?   (empty? errors)
     :errors   errors
     :digests  digests
     :transfer transfer
     :taken-by taken
     :after    after}))

(defn recovered-leader-checker
  "judge, with the operations' counts, and who took the lead on from the
  target (`-` nobody, `?` not read), appended to transfer.txt."
  []
  (reify checker/Checker
    (check [_ test history _]
      (let [{:keys [transfer taken-by after digests] :as judged} (judge history)]
        (when transfer
          (spit (store/path! test "transfer.txt")
                (str "ok=" (:ok after 0) " fail=" (:fail after 0) " info=" (:info after 0)
                     " taken_by=" (cond taken-by              (:node taken-by)
                                         (some :led digests)   "-"
                                         :else                 "?") " taken_ballot=" (:ballot taken-by "-") "\n")
                :append true))
        judged))))
