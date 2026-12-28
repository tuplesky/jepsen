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

(def ^:dynamic *max-steps*
  "How many steps the search for an explanation may take, and the one for what
  to blame. What isn't found by then is undecided."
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
  "Whether the absences can all be explained beside `at`: true, false, or
  :undecided when the steps ran out first. Takes the one with the fewest
  explanations first."
  [{:keys [deleters gone-by steps] :as given} at absences]
  (let [used (set (vals at))
        left (for [a absences, :let [os (options deleters at used a)], :when (not (true? os))]
               [a os])]
    (cond (empty? left)                         true
          (some (comp empty? second) left)      false
          (< *max-steps* (vswap! steps inc))    :undecided
          :else
          (let [[_ os] (apply min-key (comp count second) left)
                absences (map first left)]
            (reduce (fn [result [{:keys [id puts]} r]]
                      (let [more (for [m puts, :let [by (gone-by m r)], :when by] [m r by])
                            then (solve given (assoc at id r) (concat more absences))]
                        (cond (true? then) (reduced true)
                              then         :undecided
                              :else        result)))
                    false
                    os)))))

(defn unexplained
  "The absences that the writes can't explain beside the others, as {:wrong
  absences}, with :undecided? if there are none but the search ended too early
  to say so. `gone-by` is a function of a member and a revision: if a put there
  has to have been deleted by an unknown write since, the revision where it was
  gone, or nil."
  [writes gone-by absences]
  (let [deleters (reduce (fn [m [k w]] (update m k conj w))
                         {}
                         (for [w writes, m (:deletes w)] [m w]))
        search   (fn [] {:deleters deleters, :gone-by gone-by, :steps (volatile! 0)})
        absences (sort-by last absences)
        together (solve (search) {} absences)]
    (if (true? together)
      {:wrong []}
      ; Blame each that can't be added to those before it.
      (let [given (search)
            wrong (second (reduce (fn [[kept wrong] a]
                                    (case (solve given {} (conj kept a))
                                      true       [(conj kept a) wrong]
                                      false      [kept (conj wrong a)]
                                      :undecided [kept wrong]))
                                  [[] []]
                                  absences))]
        (cond (seq wrong)  {:wrong wrong}
              together     {:wrong [], :undecided? true}
              ; Something is, but there was no time to tell what.
              :else        {:wrong absences})))))
