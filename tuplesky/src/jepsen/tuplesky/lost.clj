(ns jepsen.tuplesky.lost
  "Whether writes of unknown outcome explain what a list lacks.

  A list of a group at some revision lacks members that a known write put
  last. That is right only if writes whose answers were lost deleted them,
  each at a revision of its own that no other write has. Such a write did all
  of its changes: a member that it deleted isn't there in an older version,
  and one that it put is there, unless something replaced it later. That may
  be another lost write, which has to fit in the same way.

  `explained?` looks for revisions that fit all of it at once. The writes are
  {:id, :above and :upto, the revisions that it has to lie between, :deletes,
  the set of members that it deletes, and :puts, those that it puts and the
  list lacks}.")

(defn- deadlines
  "Each job's last revision, given that a job is before those that `edges`, as
  [before after], put after it."
  [jobs edges]
  (reduce (fn [upto _]
            (reduce (fn [upto [a b]] (update upto a min (dec (upto b)))) upto edges))
          (into {} (for [[id j] jobs] [id (:upto j)]))
          jobs))

(defn- fits?
  "Whether each job can have one of the `free` revisions, a sorted set, for
  itself. Gives each revision in turn to the job that has to be done first."
  [free jobs edges]
  (let [upto (deadlines jobs edges)]
    (loop [left (set (keys jobs))
           free (when (seq jobs) (subseq free > (reduce min (map :above (vals jobs)))))]
      (cond (empty? left) true
            (empty? free) false
            :else
            (let [r     (first free)
                  ready (filter (fn [id]
                                  (and (< (:above (jobs id)) r)
                                       (not-any? (fn [[a b]] (and (= b id) (left a))) edges)))
                                left)]
              (cond (some #(< (upto %) r) left) false
                    (empty? ready)              (recur left (rest free))
                    :else (recur (disj left (apply min-key upto ready)) (rest free))))))))

(defn- solve
  "Whether the goals can be met beside the jobs, which are the writes that have
  to have happened. A goal is [:gone member r], a deletion above revision r, or
  [:replaced member id], one of what the job put."
  [{:keys [writes free deleted] :as given} jobs edges goals]
  (if-let [[kind member after] (first goals)]
    (let [deleters (filter #((:deletes %) member) writes)
          go       (fn [jobs edges goals]
                     (and (fits? free jobs edges) (solve given jobs edges goals)))
          ; With this write as the one that deletes the member.
          with     (fn [{:keys [id puts] :as w}]
                     (let [job   (cond-> (jobs id (select-keys w [:above :upto]))
                                   (= :gone kind) (update :above max after))]
                       (go (assoc jobs id job)
                           (cond-> edges (= :replaced kind) (conj [after id]))
                           (concat (when-not (jobs id) (for [m puts] [:replaced m id]))
                                   (rest goals)))))]
      (boolean
        (or (when-let [r (and (= :replaced kind) (deleted member))]
              (go (update-in jobs [after :upto] min (dec r)) edges (rest goals)))
            (some with deleters))))
    true))

(defn explained?
  "Whether the writes can have deleted every one of `members`, as [member r],
  after its last known change at revision r. `free` are the revisions that no
  write is known to have, sorted, and `deleted` the last known deletion of
  other members, by member."
  [writes free deleted members]
  (solve {:writes writes, :free free, :deleted deleted} {} #{}
         (for [[m r] members] [:gone m r])))
