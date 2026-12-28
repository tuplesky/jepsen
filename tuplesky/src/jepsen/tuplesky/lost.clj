(ns jepsen.tuplesky.lost
  "Whether writes of unknown outcome explain what the lists of a history lack.

  A list lacks members that a known write put last. That is right only if
  writes whose answers were lost deleted them, each at a revision of its own
  that no other write has. Such a write did all of its changes: what it put is
  there too, unless something replaced it later. That may be another lost
  write, which has to fit in the same way.

  `unexplained` looks for revisions that fit all of it at once. The writes are
  {:id, :revisions, the ones that it may have, :deletes, the set of members
  that it deletes, and :puts, the members that it puts}. An absence is [member
  after by]: it was there last at revision `after`, and gone at `by`.")

(def max-steps
  "How long one search may go on. Lost writes that one can't rule out by then
  count as an explanation."
  20000)

(defn- options
  "What would explain an absence beside the revisions `at` which writes are
  taken to have happened: true if it is explained, or each [write revision]."
  [deleters at used [member after by]]
  (let [in? (fn [r] (and (< after r) (<= r by)))
        ws  (deleters member)]
    (or (some (fn [w] (some-> (at (:id w)) in? (or nil))) ws)
        (for [w ws, :when (not (at (:id w)))
              r (:revisions w), :when (and (in? r) (not (used r)))]
          [w r]))))

(defn- solve
  "Whether the absences can all be explained beside `at`. Takes the one with
  the fewest explanations first."
  [{:keys [deleters gone-by steps] :as given} at absences]
  (let [used (set (vals at))
        left (for [a absences, :let [os (options deleters at used a)], :when (not (true? os))]
               [a os])]
    (cond (empty? left)                         true
          (some (comp empty? second) left)      false
          (< max-steps (vswap! steps inc))      true
          :else
          (let [[_ os] (apply min-key (comp count second) left)
                absences (map first left)]
            (boolean
              (some (fn [[{:keys [id puts]} r]]
                      (solve given
                             (assoc at id r)
                             (concat (for [m puts, :let [by (gone-by m r)], :when by] [m r by])
                                     absences)))
                    os))))))

(defn unexplained
  "The absences that the writes can't explain beside the others. `gone-by` is a
  function of a member and a revision: if a put there has to have been deleted
  by an unknown write since, the revision where it was gone, or nil."
  [writes gone-by absences]
  (let [deleters   (reduce (fn [m [k w]] (update m k conj w))
                           {}
                           (for [w writes, m (:deletes w)] [m w]))
        explained? (fn [absences]
                     (solve {:deleters deleters, :gone-by gone-by, :steps (volatile! 0)}
                            {}
                            absences))
        absences   (sort-by last absences)]
    (when-not (explained? absences)
      ; Blame each that can't be added to those before it.
      (second (reduce (fn [[kept bad] a]
                        (if (explained? (conj kept a))
                          [(conj kept a) bad]
                          [kept (conj bad a)]))
                      [[] []]
                      absences)))))
