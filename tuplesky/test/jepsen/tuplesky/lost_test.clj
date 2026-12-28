(ns jepsen.tuplesky.lost-test
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen.tuplesky.lost :as lost]))

(defn write [id revisions puts deletes]
  {:id id, :revisions revisions, :puts puts, :deletes (set deletes)})

(defn explained?
  "Whether writes explain that these members are absent, all last there at
  revision 1."
  [writes members & [deleted]]
  (lost/explained? writes (or deleted {}) (for [m members] [m 1])))

(deftest one-write
  (is (explained? [] []))
  (is (not (explained? [] [:x])))
  (is (explained? [(write 1 [2] [] [:x])] [:x]))
  (testing "needs a revision, above the member's"
    (is (not (explained? [(write 1 [] [] [:x])] [:x])))
    (is (not (explained? [(write 1 [1] [] [:x])] [:x]))))
  (testing "explains only what it deletes"
    (is (explained? [(write 1 [2] [] [:x :y])] [:x :y]))
    (is (not (explained? [(write 1 [2] [] [:x])] [:x :y]))))
  (testing "whose put has to be deleted later"
    (is (not (explained? [(write 1 [2 3] [:p] [:x])] [:x])))
    (is (explained? [(write 1 [2 3] [:p] [:x])] [:x] {:p 4}))
    (is (not (explained? [(write 1 [3] [:p] [:x])] [:x] {:p 3})))))

(deftest several-writes
  (testing "need a revision each"
    (is (explained? [(write 1 [2 3] [] [:x]) (write 2 [2 3] [] [:y])] [:x :y]))
    (is (not (explained? [(write 1 [2] [] [:x]) (write 2 [2] [] [:y])] [:x :y]))))
  (testing "whichever has the fewer to choose from"
    (is (explained? [(write 1 [2 3] [] [:x]) (write 2 [2] [] [:y])] [:x :y]))
    (is (explained? [(write 1 [2 4] [] [:x]) (write 2 [2 3 5] [] [:y]) (write 3 [2] [] [:z])]
                    [:x :y :z]))
    (is (not (explained? [(write 1 [2 4] [] [:x]) (write 2 [2 4] [] [:y])
                          (write 3 [2 4] [] [:z])]
                         [:x :y :z]))))
  (testing "one after the other whose put it deletes"
    (let [ws (fn [revisions] [(write 1 [2 3] [:p] [:x]) (write 2 revisions [] [:p])])]
      (is (explained? (ws [2 3]) [:x]))
      (is (not (explained? (ws [2]) [:x])))
      (is (explained? (ws [4]) [:x]))))
  (testing "that would have to delete each other's puts"
    (let [ws [(write 1 [2 3 4 5] [:p] [:x :q]) (write 2 [2 3 4 5] [:q] [:p])]]
      (is (not (explained? ws [:x])))
      (is (explained? (conj ws (write 3 [2 3 4 5] [] [:q])) [:x]))))
  (testing "where only the second to be tried fits"
    (is (explained? [(write 1 [2] [:p] [:x]) (write 2 [2] [] [:x])] [:x]))))

(deftest by-brute-force
  ; Every choice of writes and revisions, against the search.
  (let [members [:a :b :c :d]
        r       (java.util.Random. 7)
        pick    (fn [xs p] (vec (filter (fn [_] (< (.nextDouble r) p)) xs)))
        ok?     (fn [writes at deleted absent]
                  (let [chosen (filter (comp at :id) writes)
                        gone   (fn [m r]
                                 (some (fn [w] (and ((:deletes w) m) (< r (at (:id w))))) chosen))]
                    (and (every? #(gone % 1) absent)
                         (every? (fn [w]
                                   (every? (fn [m] (or (< (at (:id w)) (deleted m 0))
                                                       (gone m (at (:id w)))))
                                           (:puts w)))
                                 chosen))))
        places  (fn places [writes used]
                  (if-let [{:keys [id revisions]} (first writes)]
                    (concat (places (rest writes) used)
                            (for [r revisions, :when (not (used r))
                                  more (places (rest writes) (conj used r))]
                              (assoc more id r)))
                    [{}]))
        results (vec
                  (for [_ (range 3000)]
                    (let [writes  (vec (for [id (range (inc (.nextInt r 4)))]
                                         (let [puts (pick members 0.3)]
                                           (write id (pick (range 1 8) 0.4) puts
                                                  (remove (set puts) (pick members 0.6))))))
                          absent  (pick members 0.4)
                          deleted (into {} (for [m (pick members 0.2)] [m (+ 2 (.nextInt r 6))]))
                          brute   (boolean (some #(ok? writes % deleted absent)
                                                 (places writes #{})))]
                      (is (= brute (explained? writes absent deleted))
                          (pr-str writes absent deleted))
                      [(pos? (count absent)) brute])))
        tally   (frequencies results)]
    ; Both answers came up, often.
    (is (< 200 (tally [true true] 0)))
    (is (< 200 (tally [true false] 0)))))
