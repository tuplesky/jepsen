(ns jepsen.tuplesky.restore-test
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen.checker :as checker]
            [jepsen.tuplesky.restore :as restore]))

(defn op
  "An operation by `process`, from `start` to `end` seconds, on the old
  cluster until 50 s and on the successor from then on: its invocation and
  completion."
  [process start end f in type out]
  (let [ns   #(long (* 1e9 %))
        base {:process process, :f f, :cluster (if (< start 50) :old :successor)}]
    [(assoc base :type :invoke, :time (ns start), :value in)
     (assoc base :type type, :time (ns end), :value (if (= :ok type) out in)
                 :node "n1")]))

(defn write [start group changes revision]
  (op 0 start (+ start 0.1) :group-write [group changes] :ok [group revision]))

(defn lists [start group revision items]
  (op 1 start (+ start 0.1) :group-list [group nil] :ok
      [group {:revision revision, :items items}]))

(defn watch [start group from through batches]
  (op 1 start (+ start 0.1) :group-watch [group {:from from, :ms 1000}] :ok
      [group {:from from, :through through, :batches batches, :closed nil}]))

(defn nemesis [at f value]
  [{:process :nemesis, :type :info, :f f, :time (long (* 1e9 at)), :value value}])

; Written at revisions 5, 6 and 7, and backed up at 6.
(def written (concat (write 1 0 [[1 11] [2 12]] 5)
                     (write 2 0 [[1 nil] [3 13]] 6)
                     (write 3 0 [[2 14]] 7)))
(def restored (nemesis 50 :restore {:revision 6, :position 9, :restored true}))
(def listed   (lists 51 0 6 [[2 12 5] [3 13 6]]))
(def renewed  (write 60 restore/new-offset [[1 20]] 7))
(def stopped  (nemesis 90 :stop-successor {:panicked []}))

(defn check [& ops]
  (checker/check (restore/restore-checker) {:nodes ["n1"]}
                 (sort-by :time (apply concat ops)) {}))

(defn errors [& ops] (set (keys (:failures (apply check ops)))))

(deftest a-restore
  (let [r (check written restored listed renewed stopped
                 (watch 52 0 5 6 [[5 [[1 11] [2 12]]] [6 [[1 nil] [3 13]]]])
                 ; Its own group moves the successor on, not the old one.
                 (lists 61 0 7 [[2 12 5] [3 13 6]]))]
    (is (= true (:valid? r)))
    (is (= [2 1 1] ((juxt :in-backup :lost :new) r)))
    (is (= {:revision 6, :position 9} (:backup r)))))

(deftest too-little-to-tell
  (is (= :unknown (:valid? (check written restored listed stopped))))
  (is (= :unknown (:valid? (check restored (lists 51 0 6 []) renewed stopped))))
  (let [r (check written restored renewed stopped)]
    (is (= :unknown (:valid? r)))
    (is (= [["n1" 0]] (:unlisted r)))))

(deftest failed-restores
  (is (= #{:not-restored} (errors written (nemesis 50 :restore nil))))
  (is (= #{:not-restored} (errors written (nemesis 50 :restore :nothing-backed-up))))
  (is (= #{:panicked} (errors written restored listed renewed
                              (nemesis 90 :stop-successor {:panicked ["n1"]})))))

(deftest a-successor-that-lacks-something
  (testing "a key"
    (is (= #{:missing} (errors written restored renewed (lists 51 0 6 [[3 13 6]])))))
  (testing "a deletion"
    (is (= #{:missing} (errors written restored renewed
                               (lists 51 0 6 [[1 11 5] [2 12 5] [3 13 6]])))))
  (testing "a deletion's event"
    (is (contains? (errors written restored renewed listed
                           (watch 52 0 5 6 [[5 [[1 11] [2 12]]] [6 [[3 13]]]]))
                   :deletions)))
  (testing "a revision of its history"
    (is (= #{:missing} (errors written restored renewed listed
                               (watch 52 0 5 6 [[5 [[1 11] [2 12]]]]))))))

(deftest a-successor-that-has-too-much
  (is (contains? (errors written restored renewed (lists 51 0 7 [[2 14 7] [3 13 6]])) :kept))
  (is (= #{:kept} (errors written restored renewed listed
                          (watch 52 0 6 7 [[6 [[1 nil] [3 13]]] [7 [[2 14]]]]))))
  (testing "a value that nobody wrote"
    (is (= #{:unwritten} (errors written restored renewed
                                 (lists 51 0 6 [[2 12 5] [3 13 6] [4 99 6]]))))))

(deftest a-successor-that-goes-back
  (is (contains? (errors written restored listed renewed (lists 52 0 4 [])) :rewound))
  (is (contains? (errors written restored listed (write 60 restore/new-offset [[1 20]] 6))
                 :rewound))
  (testing "a write of its own that a later list lacks"
    (is (contains? (errors written restored listed renewed
                           (lists 62 restore/new-offset 6 []))
                   :stale))))

(deftest a-lease-of-the-old-cluster
  (is (= #{} (errors written restored listed renewed
                     (op 0 53 53.1 :lease-ttl [restore/lease-key nil] :fail nil)
                     (op 0 54 54.1 :lease-read [restore/lease-key 3] :ok [restore/lease-key [1 1 1]]))))
  (is (= #{:lease} (errors written restored listed renewed
                           (op 0 53 53.1 :lease-ttl [restore/lease-key nil] :ok [restore/lease-key {:renewals 0, :keys 3}]))))
  (is (= #{:leased-keys} (errors written restored listed renewed
                                 (op 0 54 54.1 :lease-read [restore/lease-key 3] :ok [restore/lease-key [1 nil 1]])))))

(deftest recovery-points
  (is (= {:position 12, :revision 9}
         (restore/recovery-point
           "backup source=11 domain=22\nrecovery_point position=12 revision=9 retention_floor=1 root=ab\n")))
  (is (thrown? Exception (restore/recovery-point "nothing"))))
