(ns jepsen.tuplesky.restore
  "Restoring a backup into a new cluster (TupleSky's design, Section 22.2,
  and docs/operations/disaster-recovery.md).

  The clients write and list the groups of jepsen.tuplesky.watch. Halfway
  through, under the test's faults, one voter is killed, its store backed up
  with `coordd backup`, and the voter started again. After everything else
  that the test does, every voter is killed for good. A successor is
  provisioned, a cluster of its own whose genesis names the backup, and
  restored with `coordd restore` on each of the same nodes. Then the clients
  read the old groups on every voter, their history too, and write new ones.

  A backup is one voter's state at one revision, the recovery point, which it
  names. The successor must hold exactly what the old cluster had then:

  :missing      a list lacks a change at or below the recovery point, or a
                watch from there does;
  :kept         an answer has a change from above it;
  :rewound      the successor answers with a revision below it, or gives a new
                write one that isn't above it;
  :lease        a lease of the old cluster is still there;
  :leased-keys  a snapshot of the keys that it held isn't what was put there;
  :panicked     a voter of the successor panicked;
  :not-restored the restore failed, or the successor didn't come up.

  The other errors are those of jepsen.tuplesky.watch, for the old cluster's
  history, the successor's, and what the two say of the same revisions. The
  result is :unknown when no write is known to be in the backup, when the
  successor took no write, or when :unasked names what a voter of it never
  answered: some old group's list, its history up to the recovery point, or
  what became of the lease. It is too when the search for what explains the
  lists took too long: :undecided counts those that lack something.

  The writes that were acknowledged above the recovery point are lost, as a
  restore's always are, and only counted."
  (:require [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.tools.logging :refer [info warn]]
            [jepsen [checker :as checker]
                    [client :as jclient]
                    [control :as c]
                    [generator :as gen]
                    [nemesis :as n]
                    [random :as rand]
                    [store :as store]
                    [util :refer [meh]]]
            [jepsen.tuplesky [client :as client]
                             [db :as db]
                             [nemesis :as tn]
                             [transfer :as transfer]
                             [watch :as watch]]
            [slingshot.slingshot :refer [throw+]]))

(def lease-key
  "The key of the one lease that the old cluster grants. No group has this
  number: a lease's keys and a group's are named alike."
  3000000000)

(def new-offset
  "Added to a group's number on the successor, for writes of its own."
  2000000000)

(def leased
  "What the lease's keys hold."
  [1 1 1])

(def lease-ttl-secs
  "Longer than any test, so only the restore ends the lease."
  3600)

;; Backing up and restoring

(def backup-dir "Where a node's backup goes." (str db/dir "/backup"))

(def root "Where the successor's bundles go on a node." (str db/dir "/successor"))

(defn successor-dir
  "The successor's run directory on the control node."
  [test]
  (str (:run-dir test) "/successor"))

(defn recovery-point
  "What `coordd backup` or `verify` says of the backup's boundary."
  [said]
  (let [[_ position revision]
        (re-find #"(?m)^recovery_point position=(\d+) revision=(\d+)" said)]
    (when-not revision
      (throw+ {:type ::no-recovery-point, :said said}))
    {:position (parse-long position), :revision (parse-long revision)}))

(defn- coordd!
  "Runs a `coordd` subcommand in this node's bundle."
  [test node & args]
  (c/su (c/cd (db/bundle (db/voter test node))
              (apply c/exec db/binary :--config "coordd.toml" args))))

(defn- on
  "Runs `f`, a function of the test and the node, on one node."
  [test node f]
  (get (c/on-nodes test [node] f) node))

(defn- shipped
  "The control node's copy of the backup."
  [test]
  (str (:run-dir test) "/backup"))

(defn back-up!
  "Backs one voter up, stopped, as `coordd backup` needs it, and starts it
  again. Copies the backup to the control node."
  [test]
  (let [node (rand/nth (:nodes test))
        said (on test node
                 (fn [test node]
                   (db/kill! test node)
                   (try (let [said (coordd! test node :backup :--out backup-dir)]
                          (c/su (c/exec :tar :czf (str backup-dir ".tgz")
                                        :-C db/dir "backup")
                                (c/exec :chmod "644" (str backup-dir ".tgz")))
                          said)
                        (finally (db/start! test node)))))
        copy (str (shipped test) ".tgz")]
    (on test node (fn [_ _] (c/download [(str backup-dir ".tgz")] copy)))
    (db/sh! "tar" "xzf" copy "-C" (:run-dir test))
    (assoc (recovery-point said) :node node)))

(defn restore!
  "Stops every voter, provisions the backup's successor, restores it on every
  node and starts it. Returns once every voter is linked to the others."
  [test]
  (c/on-nodes test (fn [test node] (db/kill! test node)))
  (let [test' (assoc test :run-dir (successor-dir test), :restores (shipped test))
        peers (dec (count (:nodes test)))]
    (.mkdirs (io/file (:run-dir test')))
    (db/provision! test')
    (binding [db/*root* root]
      (c/on-nodes test'
        (fn [test node]
          (let [n   (db/voter test node)
                tgz (str root ".tgz")]
            (c/su (c/exec :rm :-rf root backup-dir)
                  (c/exec :mkdir :-p root))
            (c/upload [(str (:run-dir test) "/n" n ".tgz")] tgz)
            (c/upload [(str (:restores test) ".tgz")] (str backup-dir ".tgz"))
            (c/su (c/exec :tar :xzf tgz :-C root)
                  (c/exec :tar :xzf (str backup-dir ".tgz") :-C db/dir))
            (info "Voter" n (coordd! test node :restore :--dir backup-dir
                                     :--fencing "fencing.json")))))
      (c/on-nodes test' db/start!)
      (c/on-nodes test'
        (fn [test node]
          (let [n (db/voter test node)]
            (db/await-log! n "^coordd phase=" #"phase=live" 60000 "live")
            (db/await-log! n "^peers connected=" (re-pattern (str "=" peers " of"))
                           60000 "peer plane meshed")
            (db/await-log! n "^voters submittable=" (re-pattern (str "=" peers " of"))
                           60000 "collector links up")))))))

(defn stop!
  "Stops the successor and keeps its logs as coordd-successor.log. Returns the
  nodes whose voter panicked."
  [test]
  (binding [db/*root* root]
    (->> (c/on-nodes test
           (fn [test node]
             (db/kill! test node)
             (let [log (db/logfile (db/voter test node))]
               (c/download [log] (.getCanonicalPath
                                   (store/path! test node "coordd-successor.log")))
               (= "yes" (c/exec :bash :-c (str "grep -q 'panicked at' " log
                                               " && echo yes || echo no"))))))
         (filter val)
         (map key)
         sort
         vec)))

; `point` is the last backup's recovery point, as back-up! returns it.
(defrecord Restore [point]
  n/Reflection
  (fs [_] #{:backup :restore :stop-successor})

  n/Nemesis
  (setup! [this _] this)

  (invoke! [_ test op]
    (assoc op :value
           (case (:f op)
             :backup  (reset! point (back-up! test))
             :restore (if-let [p @point]
                        (do (restore! test) (assoc p :restored true))
                        :nothing-backed-up)
             :stop-successor {:panicked (stop! test)})))

  (teardown! [_ _]))

;; The client

(defn- shim!
  "This process's client of the operation's cluster, opened when it is first
  needed: neither cluster is there for all of the test."
  [open client test node cluster]
  (or (@open cluster)
      (let [test (cond-> test
                   (= :successor cluster) (assoc :run-dir (successor-dir test)))
            c    (jclient/open! client test node)]
        (swap! open assoc cluster c)
        c)))

(defrecord RestoreClient [client node open]
  jclient/Client
  (open! [this _test node]
    (assoc this :node node, :open (atom {})))

  (setup! [this test])

  (invoke! [_ test op]
    (let [op (assoc op :node node)
          c  (try (shim! open client test node (:cluster op))
                  (catch Exception e
                    (Thread/sleep 500)
                    e))]
      (if (instance? Exception c)
        (assoc op :type :fail, :error [:no-client (str (or (ex-message c) c))])
        (jclient/invoke! c test op))))

  (teardown! [this test])

  (close! [this test]
    (doseq [c (vals @open)]
      (meh (jclient/close! c test)))))

;; Histories

(defn- ok? [o] (= :ok (:type o)))

(defn- cap
  "An answer with nothing above revision `r`."
  [r o]
  (update o :out
          (fn [out]
            (cond-> out
              (:revision out) (update :revision min r)
              (:items out)    (update :items (partial filterv (fn [[_ _ m]] (<= m r))))
              (:through out)  (update :through min r)
              (:batches out)  (update :batches (partial filterv #(<= (first %) r)))))))

(defn- revisions
  "The revisions of the changes in an answer."
  [{:keys [out]}]
  (concat (map #(nth % 2) (:items out)) (map first (:batches out))))

(defn- by-group [ops]
  (group-by :key (filter #(#{:group-write :group-list :group-watch} (:f %)) ops)))

(defn- watches [ops]
  (filter #(and (ok? %) (= :group-watch (:f %))) ops))

(defn- cluster-errors
  "What the operations on one cluster's groups got wrong by themselves, but for
  what their lists hold: [errors placed]. `all` are the operations whose
  revisions must fit real time, which other groups' may be among."
  [ops all]
  (let [groups (for [[_ ops] (by-group ops)] [ops (watch/placed ops)])
        places (map second groups)]
    [(apply merge-with concat
            {:stale      (watch/stale all (into {} (map :revision places)))
             :mismatched (watch/shared-revisions places)}
            (for [[ops p] groups]
              (merge (:errors p) (watch/watch-errors (:at p) (watches ops)))))
     places]))

(defn- restored-errors
  "What the successor's answers about the old cluster's groups got wrong, and
  either cluster's lists of them, given the recovery point `r`, both clusters'
  operations on the groups, and what the old cluster had `reached` by when, the
  backup included."
  [r reached old new]
  (let [old-of (by-group old)
        new-of (by-group new)
        groups (for [k (distinct (mapcat keys [old-of new-of]))
                     :let [new    (new-of k)
                           capped (map (partial cap r) new)
                           both   (concat (old-of k) capped)]]
                 {:new new, :capped capped, :both both, :placed (watch/placed both)})
        places (map :placed groups)
        listed (watch/list-errors places reached)
        ; A list of the old cluster can be what doesn't fit the successor's.
        {missing true, bad-list false} (group-by (comp boolean :successor) (:bad-list listed))]
    (apply merge-with concat
           ; Writes that only the successor's answers place.
           {:stale      (watch/behind reached
                                      (watch/writes-asked (into {} (map :revision places))))
            :mismatched (watch/shared-revisions places)
            :bad-list   bad-list
            :missing    missing
            :undecided  (:undecided listed)}
           (for [{:keys [new capped both placed]} groups]
             (merge
               ; Whatever the two clusters say differently of one revision.
               (select-keys (:errors placed) [:unwritten :twice :mismatched :deletions])
               (select-keys (watch/watch-errors (:at placed) (watches both))
                            [:disordered :violation])
               {:missing (:missed (watch/watch-errors (:events placed) (watches capped)))
                :kept    (for [o new, :when (and (ok? o) (some #(< r %) (revisions o)))]
                           (update o :out dissoc :items :batches))})))))

(defn- unasked
  "What a voter of the successor never answered, as [node question] or, for a
  group, [node question group]. `groups` are the old cluster's."
  [new r nodes groups]
  (let [answered (into #{}
                       (keep (fn [{:keys [f key node type error out]}]
                               (case [f type]
                                 [:group-list :ok]  [node :list key]
                                 [:group-watch :ok] (when (<= r (or (:through out) 0))
                                                      [node :watch key])
                                 [:lease-read :ok]  [node :lease-read]
                                 [:lease-ttl :ok]   [node :lease-ttl]
                                 [:lease-ttl :fail] (when (= "lease-not-found" error)
                                                      [node :lease-ttl])
                                 nil)))
                       new)]
    (vec (for [node nodes
               q    (concat [[:lease-ttl] [:lease-read]]
                            (for [k (sort groups), f [:list :watch]] [f k]))
               :let [q (into [node] q)]
               :when (not (answered q))]
           q))))

(defn analyze
  "Checks a history whose restore came back with recovery point `r`, from the
  backup that was done at time `backed-up`: {:errors, and what the checker
  reports}."
  [history r backed-up nodes]
  (let [cluster  (group-by #(= :successor (:cluster %)) history)
        old      (watch/operations (cluster false))
        new      (map #(assoc % :successor true) (watch/operations (cluster true)))
        [ours theirs] ((juxt filter remove) #(<= new-offset (:key %)) new)
        leases   (filter #(and (#{:lease-ttl :lease-read} (:f %)) (ok? %)) new)
        acked    (filter #(and (ok? %) (= :group-write (:f %))) old)
        ; The first write comes after the lease has its keys, so a backup
        ; with any write has them too.
        attached (some #(and (ok? %) (= :lease-attach (:f %))) old)
        ; The backup is an answer too: its voter had reached `r`.
        reached  (cons [backed-up r {:f :backup, :end backed-up}] (watch/reached old))
        [new-errors places] (cluster-errors ours new)
        errors
        (merge-with concat
                    (first (cluster-errors old old))
                    new-errors
                    (watch/list-errors places (watch/reached new))
                    (restored-errors r reached old theirs)
                    {:rewound (concat
                                (for [o (watch/lists new), :when (< (:revision (:out o)) r)]
                                  (update o :out dissoc :items))
                                (for [o ours, :when (and (ok? o) (= :group-write (:f o))
                                                         (<= (:out o) r))]
                                  o))
                     :lease       (filter #(= :lease-ttl (:f %)) leases)
                     :leased-keys (filter #(and (= :lease-read (:f %)) (not= leased (:out %)))
                                          leases)})]
    {:errors    (dissoc errors :undecided)
     :undecided (count (:undecided errors))
     :in-backup (count (filter #(<= (:out %) r) acked))
     :lost      (count (filter #(< r (:out %)) acked))
     :new       (count (filter #(and (ok? %) (= :group-write (:f %))) ours))
     :unasked   (cond->> (unasked new r nodes (keys (by-group old)))
                  (not attached) (into [[:lease-attach]]))}))

(defn restore-checker
  "Checks the restore: see this namespace's docstring."
  []
  (reify checker/Checker
    (check [_ test history _opts]
      (let [done     (fn [f] (->> history
                                  (filter #(and (= :nemesis (:process %)) (= f (:f %))
                                                (map? (:value %))))
                                  last))
            restored (:value (done :restore))
            panicked (:panicked (:value (done :stop-successor)))
            {:keys [errors] :as a} (when restored
                                     (analyze (filter (comp integer? :process) history)
                                              (:revision restored) (:time (done :backup))
                                              (:nodes test)))
            failures (into (sorted-map)
                           (for [[kind es] (cond-> (or errors {:not-restored [(:value (done :backup))]})
                                             (seq panicked) (assoc :panicked panicked))
                                 :when (seq es)]
                             [kind {:count (count es), :first (vec (take 5 es))}]))]
        (merge {:valid?   (cond (seq failures) false
                                (or (zero? (:in-backup a)) (zero? (:new a))
                                    (pos? (:undecided a))
                                    (seq (:unasked a))) :unknown
                                :else true)
                :backup   (dissoc restored :restored)
                :failures failures}
               (dissoc a :errors))))))

;; Operations

(defn- on-old [op] (assoc op :cluster :old))
(defn- on-new [op] (assoc op :cluster :successor))

(defn- group-ops
  "Writes and lists of the groups from `offset`."
  [offset values]
  (gen/mix (into [(fn [_ _] (watch/list-op offset))]
                 (repeat 4 (fn [_ _] (watch/write-op offset values))))))

(defn restored-reads
  "What each thread asks its voter of the successor first: every group of the
  old cluster, whole and from some revision on that the backup had, and the
  lease. Twice, for an answer that was missed."
  [r]
  (for [_  (range 2)
        op (concat
             (for [offset [0 transfer/key-offset], k (range watch/groups)
                   op     [{:f :group-list, :value [(+ offset k) nil]}
                           {:f     :group-watch
                            :value [(+ offset k) {:from (inc (rand/long (max 1 r))), :ms 1000}]}]]
               op)
             [{:f :lease-ttl, :value [lease-key nil]}
              {:f :lease-read, :value [lease-key (count leased)]}])]
    (on-new (assoc op :type :invoke))))

(defn epilogue
  "The end of the test, after everything that is asked of the old cluster."
  [point values throttled]
  (gen/phases
    (gen/log "Restoring the backup into a new cluster")
    (gen/nemesis {:type :info, :f :restore})
    (gen/clients (delay (gen/each-thread (restored-reads (:revision @point 1)))))
    (gen/clients (gen/time-limit 10 (throttled (gen/map on-new (group-ops new-offset values)))))
    (gen/clients (delay (gen/each-thread (restored-reads (:revision @point 1)))))
    (gen/nemesis {:type :info, :f :stop-successor})))

(defn workload
  "The restore workload."
  [opts]
  (let [point  (atom nil)
        values (atom 0)
        ops    (fn [offset] (gen/map on-old (group-ops offset values)))]
    {:client            (RestoreClient. (client/client) nil nil)
     :checker           (restore-checker)
     :nemesis-package   {:nemesis (Restore. point)
                         :perf    #{{:name  "backup"
                                     :fs    #{:backup :restore :stop-successor}
                                     :color "#C8B0D8"}}}
     :nemesis-generator (tn/at (/ (:time-limit opts 60) 2) {:type :info, :f :backup})
     ; The lease first, and a few looks at it: the successor must know no
     ; such lease, so they are the only ones that find it.
     :generator         (gen/phases
                          (gen/until-ok
                            (repeat 5 {:type  :invoke, :f :lease-grant, :cluster :old
                                       :value [lease-key lease-ttl-secs]}))
                          (gen/until-ok
                            (repeat 5 {:type  :invoke, :f :lease-attach, :cluster :old
                                       :value [lease-key [(count leased) (first leased)]]}))
                          (repeat 3 {:type  :invoke, :f :lease-ttl, :cluster :old
                                     :value [lease-key nil]})
                          (ops 0))
     :late-generator    (ops transfer/key-offset)
     :final-generator   (for [k (range watch/groups)]
                          (on-old {:type :invoke, :f :group-list, :value [k nil]}))
     :epilogue          (partial epilogue point values)}))
