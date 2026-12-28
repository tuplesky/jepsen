(ns jepsen.tuplesky.watch-test
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen [checker :as checker]
                    [client :as jclient]]
            [jepsen.tuplesky [lost :as lost]
                             [watch :as watch]]))

(defn op
  "An operation by `process`, from `start` to `end` seconds: its invocation
  and completion, on node n1 unless `more` says."
  [process start end f in type out & [more]]
  (let [base (merge {:process process, :f f} more)
        ns   #(long (* 1e9 %))]
    [(assoc base :type :invoke, :time (ns start), :value in)
     (merge {:node "n1"} base {:type type, :time (ns end), :value out})]))

(defn write [start revision changes & [type]]
  (op 0 start (+ start 0.1) :group-write [1 changes] (or type :ok)
      [1 (if (= :ok (or type :ok)) revision changes)]))

(defn watch [start end from through batches & [closed more]]
  (op 1 start end :group-watch [1 {:ms 1000}] :ok
      [1 (merge {:from from, :through through, :batches batches, :closed closed}
                (:out more))]
      (dissoc more :out)))

(defn listing [start revision items]
  (op 2 start (+ start 0.1) :group-list [1 nil] :ok [1 {:revision revision, :items items}]))

(defn compact [start revision]
  (op 3 start (+ start 0.1) :compact 0.5 :ok revision))

(defn history [& ops] (sort-by :time (apply concat ops)))

(defn check [& ops]
  (checker/check (watch/watch-checker) {:nodes ["n1"]} (apply history ops) {}))

(defn errors [& ops]
  (set (keys (:failures (apply check ops)))))

(def w1 (write 1 1 [[0 10] [1 11]]))
(def w2 (write 2 2 [[1 12]]))
(def w3 (write 3 3 [[2 13] [0 nil] [5 nil]]))
(def b1 [1 [[0 10] [1 11]]])
(def b2 [2 [[1 12]]])
; Member 5 wasn't there to delete.
(def b3 [3 [[2 13] [0 nil]]])
(def final (watch 60 62 1 3 [b1 b2 b3] nil {:final? true}))
; For a history with changes after those.
(def on (watch 63 64 10 10 [] nil {:final? true}))

(deftest a-gap-free-watch
  (let [r (check w1 w2 w3 (watch 1.5 4 1 3 [b1 b2 b3])
                 (listing 5 3 [[1 12 2] [2 13 3]])
                 (compact 6 2)
                 (watch 7 8 1 0 [] "compacted")
                 (watch 9 10 2 3 [b2 b3])
                 final)]
    (is (true? (:valid? r)) (pr-str r))
    (is (= [3 1 1 4 3 8 {"compacted" 1}]
           ((juxt :writes :lists :compactions :watches :revisions :batches :closed) r)))))

(deftest what-a-watch-may-not-do
  (testing "leaves a change out"
    (is (= #{:missed} (errors w1 w2 w3 (watch 4 5 1 3 [b1 b3]) final))))
  (testing "says it is complete past a change it left out"
    (is (= #{:missed} (errors w1 w2 w3 (watch 4 5 1 3 [b1 b2]) final))))
  (testing "ends before a change it left out"
    (is (= #{} (errors w1 w2 w3 (watch 4 5 1 2 [b1 b2]) final))))
  (testing "gives part of a write"
    (is (contains? (errors w1 w2 w3 (watch 4 5 1 1 [[1 [[0 10]]]]) final) :mismatched)))
  (testing "gives an event nobody wrote"
    (is (= #{:unwritten} (errors w1 w2 w3 (watch 4 5 4 4 [[4 [[0 99]]]]) final on))))
  (testing "gives a deletion the write didn't have"
    (is (contains? (errors w1 w2 (watch 4 5 1 2 [[1 [[0 10] [1 11] [7 nil]]] b2]) final)
                   :unwritten)))
  (testing "gives an event twice, whichever watch does"
    (let [twice [1 [[0 10] [1 11] [0 10]]]]
      (doseq [[a b] [[b1 twice] [twice b1]]]
        (is (contains? (errors w1 (compact 2 1) (watch 3 4 1 1 [a])
                               (watch 60 62 1 1 [b] nil {:final? true}))
                       :mismatched)))))
  (testing "gives a failed write"
    (is (= #{:unwritten}
           (errors w1 w2 w3 (write 4 nil [[0 14]] :fail) (watch 5 6 4 4 [[4 [[0 14]]]]) final on))))
  (testing "gives a write twice"
    (is (contains? (errors w1 w2 w3 (watch 4 5 1 4 [b1 b2 b3 [4 [[1 12]]]]) final) :twice)))
  (testing "goes back"
    (is (= #{:disordered} (errors w1 w2 w3 (watch 4 5 1 3 [b2 b1 b3]) final))))
  (testing "starts early"
    (is (= #{:disordered} (errors w1 w2 w3 (watch 4 5 2 3 [b1 b2 b3]) final))))
  (testing "breaks the protocol"
    (is (= #{:violation} (errors w1 w2 w3 (watch 4 5 1 0 [] "violation: x") final))))
  (testing "is refused as compacted for nothing"
    (is (= #{:compacted} (errors w1 w2 w3 (watch 4 5 1 0 [] "compacted") final)))
    (is (= #{:compacted}
           (errors w1 w2 w3 (compact 4 2) (watch 5 6 2 1 [] "compacted") final)))))

(deftest deletions-and-their-events
  (let [gone  (write 4 4 [[3 14] [1 nil]])
        b4    [4 [[3 14] [1 nil]]]
        final #(watch 60 62 1 4 [b1 b2 b3 %] nil {:final? true})]
    (is (= #{} (errors w1 w2 w3 gone (final b4))))
    (testing "of a member that was there and has no event"
      (is (= #{:deletions} (errors w1 w2 w3 gone (final [4 [[3 14]]])))))
    (testing "of one that was deleted before and has one"
      (is (= #{:deletions} (errors w1 w2 w3 (write 4 4 [[3 14] [0 nil]])
                                   (final [4 [[3 14] [0 nil]]])))))
    (testing "of one that never was there and has one"
      (let [b3 [3 [[2 13] [0 nil] [5 nil]]]]
        (is (= #{:deletions} (errors w1 w2 w3 (watch 60 62 1 3 [b1 b2 b3] nil {:final? true}))))
        ; An unseen write may have put it there.
        (is (= #{} (errors w1 w2 w3 (watch 60 62 2 3 [b2 b3] nil {:final? true}))))))
    (testing "of one that an unseen write may have deleted"
      (let [unseen (write 2.5 nil [[6 15] [1 nil]] :info)
            seen   (fn [through] [(watch 5 6 1 through [b1 b2])
                                  (watch 60 62 5 5 [[5 [[3 14]]]] nil {:final? true})])
            gone   (write 4 5 [[3 14] [1 nil]])]
        (is (= #{} (apply errors w1 w2 unseen gone (seen 3))))
        (is (= #{:deletions} (apply errors w1 w2 unseen gone (seen 4))))))))

(deftest writes-to-two-groups
  (let [other (fn [revision]
                [(op 4 1 1.1 :group-write [2 [[0 20]]] :ok [2 revision])
                 (op 1 60 62 :group-watch [2 {:ms 1000}] :ok
                     [2 {:from 1, :through 9, :batches [[revision [[0 20]]]], :closed nil}]
                     {:final? true})])]
    (is (= #{} (apply errors w1 (watch 60 62 1 9 [b1] nil {:final? true}) (other 2))))
    (is (= #{:mismatched}
           (apply errors w1 (watch 60 62 1 9 [b1] nil {:final? true}) (other 1))))))

(deftest a-write-of-unknown-outcome
  (let [w4 (write 4 nil [[0 14]] :info)]
    (testing "may be seen, and then every watch must give it"
      (is (= #{} (errors w1 w2 w3 w4 (watch 5 6 4 4 [[4 [[0 14]]]]) final on)))
      (is (= #{:missed} (errors w1 w2 w3 w4 (watch 5 6 4 4 [[4 [[0 14]]]])
                                (watch 7 8 4 4 []) final on))))
    (testing "may never be"
      (is (= #{} (errors w1 w2 w3 w4 (watch 5 6 4 4 []) final))))))

(deftest lists-and-real-time
  (testing "a list without a completed write"
    (is (= #{:stale} (errors w1 w2 w3 (listing 5 2 [[0 10 1] [1 12 2]]) final))))
  (testing "a list with an old version"
    (is (= #{:bad-list} (errors w1 w2 w3 (listing 5 3 [[1 11 1] [2 13 3]]) final))))
  (testing "a list with a member twice"
    (is (= #{:bad-list} (errors w1 w2 w3 (listing 5 3 [[1 12 2] [1 12 2] [2 13 3]]) final))))
  (testing "a list with a deleted member"
    (is (= #{:bad-list} (errors w1 w2 w3 (listing 5 3 [[0 10 1] [1 12 2] [2 13 3]]) final))))
  (testing "a list without a member"
    (is (= #{:bad-list} (errors w1 w2 w3 (listing 5 3 [[2 13 3]]) final))))
  (testing "a list without a member that a write of unknown outcome deleted"
    (let [gone (write 4 nil [[4 14] [1 nil]] :info)]
      (is (= #{} (errors w1 w2 w3 gone (listing 5 4 [[2 13 3] [4 14 4]]) final on)))
      ; Its put was deleted in turn.
      (is (= #{} (errors w1 w2 w3 gone (write 4.5 5 [[6 15] [4 nil]])
                         (listing 5 5 [[2 13 3] [6 15 5]]) final on)))
      (testing "but not without its put"
        (is (= #{:bad-list} (errors w1 w2 w3 gone (listing 5 5 [[2 13 3]]) final))))
      (testing "nor at a revision where a watch saw nothing"
        (is (= #{:bad-list} (errors w1 w2 w3 gone (write 4.5 5 [[6 15] [4 nil]])
                                    (listing 5 5 [[2 13 3] [6 15 5]]) final
                                    (watch 63 64 4 5 [[5 [[6 15]]]] nil {:final? true})))))
      (testing "but not before it was asked for"
        (is (= #{:bad-list} (errors w1 w2 w3 gone (listing 3.5 3 [[2 13 3]]) final))))
      (testing "nor when it left the member"
        (is (= #{:bad-list} (errors w1 w2 w3 gone
                                    (listing 5 4 [[1 12 2] [2 13 3] [4 14 4]]) final on))))))
  (testing "a list beside a write"
    (is (= #{} (errors w1 w2 w3 (listing 2.95 2 [[0 10 1] [1 12 2]]) final))))
  (testing "a write below a revision already answered"
    ; The list then lacks it too.
    (is (= #{:stale :bad-list} (errors w1 w2 w3 (listing 4 7 [[1 12 2] [2 13 3]])
                             (write 5 6 [[3 14]])
                             (watch 60 62 1 6 [b1 b2 b3 [6 [[3 14]]]] nil {:final? true}))))))

(deftest a-search-that-ends-too-early
  (let [ops  [w1 w2 w3 (write 4 nil [[2 14] [1 nil]] :info) (write 4.5 5 [[2 15]])
              (listing 5 5 [[2 15 5]]) (compact 6 2) final on]
        told (fn [] ((juxt :valid? :undecided :failures) (apply check ops)))]
    (is (= [true 0 {}] (told)))
    (is (= [:unknown 1 {}] (binding [lost/*max-steps* 0] (told))))))

(deftest the-final-watches
  (testing "that stay behind"
    (is (= #{:unreached} (errors w1 w2 w3 (watch 60 62 1 2 [b1 b2] nil {:final? true})))))
  (testing "that miss a write that got no answer, which a watch had shown"
    (let [w4 (write 4 nil [[0 14]] :info), b4 [4 [[0 14]]]]
      (is (= #{:unreached} (errors w1 w2 w3 w4 (watch 5 6 4 4 [b4]) final)))
      ; Or only showed later, so it may have come after the final watch.
      (is (= #{} (errors w1 w2 w3 w4 final (watch 63 64 4 4 [b4] nil {:final? true}))))))
  (testing "that the voter ends where they start"
    (is (= #{:unreached} (errors w1 w2 w3 (watch 60 61 1 0 [] "sourcelost" {:final? true})))))
  (testing "that get there in steps"
    (is (= #{} (errors w1 w2 w3 (watch 60 62 1 2 [b1 b2] "slowconsumer" {:final? true})
                       (watch 63 64 3 3 [b3] nil {:final? true})))))
  (testing "that broke, or never were"
    (is (= [["n1" 1]] (:no-final-watch (check w1 (compact 2 1) (watch 60 62 1 0 [] "lost" {:final? true})))))
    (is (= :unknown (:valid? (check w1 (compact 2 1) (watch 3 4 1 1 [b1]))))))
  (testing "that start at the last change"
    (let [ends (fn [closed through batches]
                 (:valid? (check w1 (compact 2 1) (watch 3 4 1 1 [b1])
                                 (watch 60 62 2 through batches closed {:final? true}))))]
      (is (true? (ends nil 1 [])))
      (is (true? (ends "lost" 2 [])))
      ; Nothing shows that this voter still has what the earlier watch gave.
      (is (= :unknown (ends "lost" 1 [])))
      (is (= :unknown (ends "sourcelost" 1 []))))))

(defrecord Answers [asked answers]
  jclient/Client
  (open! [this _ _] this)
  (setup! [_ _])
  (invoke! [_ _ op]
    (swap! asked conj (select-keys op [:f :value]))
    (let [answer (first @answers)]
      (swap! answers rest)
      (merge op {:type :ok, :value [(if (vector? (:value op)) (first (:value op)) nil) answer]})))
  (teardown! [_ _])
  (close! [_ _]))

(deftest where-watches-start
  (let [asked   (atom [])
        answers (atom [{:revision 7, :items []}
                       {:from 8, :through 9, :batches [], :closed nil}
                       {:from 5, :through 9, :batches [], :closed nil}
                       {:from 10, :through 9, :batches [], :closed "compacted"}
                       {:revision 20, :items []}
                       {:from 21, :through 20, :batches [], :closed nil}])
        client  (jclient/open! (assoc (:client (watch/workload {}))
                                      :client (Answers. asked answers))
                               {} "n1")
        watch   #(jclient/invoke! client {} {:type :invoke, :f :group-watch, :value [1 %]})]
    (is (= {:revision 7, :items []} (:listed (second (:value (watch {:ms 1}))))))
    (watch {:ms 1, :rewind 0.5})
    (watch {:ms 1})
    (is (= "n1" (:node (watch {:ms 1}))))
    (is (= [nil {:from 8, :ms 1} {:from 5, :ms 1} {:from 10, :ms 1} nil {:from 21, :ms 1}]
           (map (comp second :value) @asked)))))
