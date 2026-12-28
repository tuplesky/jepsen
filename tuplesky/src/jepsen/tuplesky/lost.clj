(ns jepsen.tuplesky.lost
  "Whether writes of unknown outcome explain what lists of one revision lack.

  A list lacks members that a known write put last. That is right only if
  writes whose answers were lost deleted them, each at a revision of its own
  that no other write has. Such a write did all of its changes: what it put is
  there too, unless something replaced it later. That may be another lost
  write, which has to fit in the same way.

  `explained?` looks for revisions that fit all of it at once. The writes are
  {:id, :revisions, the ones that it may have, :deletes, the set of members
  that it deletes, and :puts, those that it puts and a list lacks}.")

(defn- fits?
  "Whether each job, as {id revisions}, can have a revision for itself, with
  each of the `edges`, as [before after], in order. Goes through the revisions
  with every set of jobs that may be left at each."
  [jobs edges]
  (let [last-of (update-vals jobs #(reduce max 0 %))
        ready?  (fn [left id] (not-any? (fn [[a b]] (and (= b id) (left a))) edges))]
    (loop [states #{(set (keys jobs))}
           slots  (sort (distinct (mapcat val jobs)))]
      (cond (states #{})   true
            (empty? slots) false
            :else
            (let [r (first slots)]
              (recur (into #{}
                           (comp (mapcat (fn [left]
                                           (cons left
                                                 (for [id left
                                                       :when (and (contains? (jobs id) r)
                                                                  (ready? left id))]
                                                   (disj left id)))))
                                 (filter (fn [left] (every? #(< r (last-of %)) left))))
                           states)
                     (rest slots)))))))

(defn- solve
  "Whether the goals can be met beside the jobs, which are the writes that have
  to have happened, each with the revisions left to it. A goal is [:gone member
  r], a deletion above revision r, or [:replaced member id], one of what the
  job put."
  [{:keys [writes deleted] :as given} jobs edges goals]
  (if-let [[kind member after] (first goals)]
    (let [go   (fn [id revisions edges goals]
                 (let [jobs (assoc jobs id (set revisions))]
                   (and (fits? jobs edges) (solve given jobs edges goals))))
          ; With this write as the one that deletes the member.
          with (fn [{:keys [id revisions puts]}]
                 (let [had (jobs id)]
                   (go id
                       (cond->> (or had revisions) (= :gone kind) (filter #(< after %)))
                       (cond-> edges (= :replaced kind) (conj [after id]))
                       (concat (when-not had (for [m puts] [:replaced m id]))
                               (rest goals)))))]
      (boolean
        (or (when-let [r (and (= :replaced kind) (deleted member))]
              (go after (filter #(< % r) (jobs after)) edges (rest goals)))
            (some with (filter #((:deletes %) member) writes)))))
    true))

(defn explained?
  "Whether the writes can have deleted every one of `members`, as [member r],
  after it was last there at revision r. `deleted` has the last known deletion
  of other members, by member."
  [writes deleted members]
  (solve {:writes writes, :deleted deleted} {} #{}
         (for [[m r] members] [:gone m r])))
