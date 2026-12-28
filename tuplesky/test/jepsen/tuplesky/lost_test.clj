(ns jepsen.tuplesky.lost-test
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen.tuplesky.lost :as lost]))

(defn write [id above upto puts deletes]
  {:id id, :above above, :upto upto, :puts puts, :deletes (set deletes)})

(defn explained?
  "Whether writes explain that these members are absent, all last put at
  revision 1."
  [writes free members & [deleted]]
  (lost/explained? writes (into (sorted-set) free) (or deleted {}) (for [m members] [m 1])))

(deftest one-write
  (is (explained? [] [] []))
  (is (not (explained? [] [2 3] [:x])))
  (is (explained? [(write 1 0 9 [] [:x])] [2] [:x]))
  (testing "needs a revision, above the member's and within its own bounds"
    (is (not (explained? [(write 1 0 9 [] [:x])] [] [:x])))
    (is (not (explained? [(write 1 0 9 [] [:x])] [1] [:x])))
    (is (not (explained? [(write 1 2 9 [] [:x])] [2] [:x])))
    (is (not (explained? [(write 1 0 2 [] [:x])] [3] [:x]))))
  (testing "explains only what it deletes"
    (is (explained? [(write 1 0 9 [] [:x :y])] [2] [:x :y]))
    (is (not (explained? [(write 1 0 9 [] [:x])] [2] [:x :y]))))
  (testing "whose put has to be deleted later"
    (is (not (explained? [(write 1 0 9 [:p] [:x])] [2 3] [:x])))
    (is (explained? [(write 1 0 9 [:p] [:x])] [2 3] [:x] {:p 4}))
    (is (not (explained? [(write 1 0 9 [:p] [:x])] [3] [:x] {:p 3})))))

(deftest several-writes
  (testing "need a revision each"
    (let [ws [(write 1 0 9 [] [:x]) (write 2 0 9 [] [:y])]]
      (is (explained? ws [2 3] [:x :y]))
      (is (not (explained? ws [2] [:x :y])))))
  (testing "in an order that suits both"
    (let [ws [(write 1 0 9 [] [:x]) (write 2 0 2 [] [:y])]]
      (is (explained? ws [2 3] [:x :y]))
      (is (not (explained? [(write 1 0 2 [] [:x]) (write 2 0 2 [] [:y])] [2 3] [:x :y])))))
  (testing "one after the other whose put it deletes"
    (let [ws (fn [above upto] [(write 1 0 9 [:p] [:x]) (write 2 above upto [] [:p])])]
      (is (explained? (ws 0 9) [2 3] [:x]))
      (is (not (explained? (ws 0 9) [2] [:x])))
      (is (not (explained? (ws 3 9) [2 3] [:x])))
      (is (not (explained? (ws 0 2) [2 3] [:x])))))
  (testing "that would have to delete each other's puts"
    (is (not (explained? [(write 1 0 9 [:p] [:x :q]) (write 2 0 9 [:q] [:p])]
                         [2 3 4 5] [:x])))
    (is (explained? [(write 1 0 9 [:p] [:x :q]) (write 2 0 9 [:q] [:p]) (write 3 0 9 [] [:q])]
                    [2 3 4 5] [:x])))
  (testing "where only the second to be tried fits"
    (is (explained? [(write 1 0 9 [:p] [:x]) (write 2 0 9 [] [:x])] [2] [:x]))))

(deftest by-brute-force
  ; Every choice of writes and revisions, against the search.
  (let [members [:a :b :c :d]
        pick    (fn [r p] (filter (fn [_] (< (.nextDouble r) p)) members))
        ok?     (fn [writes at deleted absent]
                  (let [chosen (filter (comp at :id) writes)
                        gone   (fn [m r]
                                 (some (fn [w] (and ((:deletes w) m) (< r (at (:id w))))) chosen))]
                    (and (every? #(< (:above %) (at (:id %)) (inc (:upto %))) chosen)
                         (every? #(gone % 1) absent)
                         (every? (fn [w]
                                   (every? (fn [m] (or (< (at (:id w)) (deleted m 0))
                                                       (gone m (at (:id w)))))
                                           (:puts w)))
                                 chosen))))
        places  (fn places [ids free]
                  (if-let [id (first ids)]
                    (concat (places (rest ids) free)
                            (for [r free, more (places (rest ids) (disj free r))]
                              (assoc more id r)))
                    [{}]))
        r       (java.util.Random. 7)
        results (for [_ (range 3000)]
                  (let [writes  (vec (for [id (range (inc (.nextInt r 4)))]
                                       (let [puts (pick r 0.3)]
                                         (write id (.nextInt r 4) (+ 3 (.nextInt r 5)) puts
                                                (remove (set puts) (pick r 0.6))))))
                        free    (into (sorted-set) (filter (fn [_] (.nextBoolean r)) (range 2 8)))
                        absent  (pick r 0.4)
                        deleted (into {} (for [m (pick r 0.2)] [m (+ 2 (.nextInt r 6))]))
                        brute   (boolean (some #(ok? writes % deleted absent)
                                               (places (map :id writes) free)))]
                    (is (= brute (explained? writes free absent deleted))
                        (pr-str writes free absent deleted))
                    [(count absent) brute]))
        tally   (frequencies (map (fn [[n b]] [(pos? n) b]) results))]
    ; Both answers came up, often.
    (is (< 200 (tally [true true] 0)))
    (is (< 200 (tally [true false] 0)))))
