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
     (cond-> (assoc base :type type, :time (ns end), :node "n1"
                         :value (if (= :ok type) out in))
       (= :fail type) (assoc :error out))]))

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

(defn lease-ttl [start type out]
  (op 0 start (+ start 0.1) :lease-ttl [restore/lease-key nil] type out))

(defn lease-read [start values]
  (op 0 start (+ start 0.1) :lease-read [restore/lease-key 3] :ok
      [restore/lease-key values]))

(def attached (op 0 0.5 0.6 :lease-attach [restore/lease-key [3 1]] :ok
                  [restore/lease-key [3 1]]))

; Written at revisions 5, 6 and 7, and backed up at 6.
(def written (concat attached
                     (write 1 0 [[1 11] [2 12]] 5)
                     (write 2 0 [[1 nil] [3 13]] 6)
                     (nemesis 2.9 :backup {:revision 6, :position 9})
                     (write 3 0 [[2 14]] 7)))
(def restored (nemesis 50 :restore {:revision 6, :position 9, :restored true}))
(def listed   (lists 51 0 6 [[2 12 5] [3 13 6]]))
(def replayed (watch 51.5 0 5 6 [[5 [[1 11] [2 12]]] [6 [[1 nil] [3 13]]]]))
(def ended    (concat (lease-ttl 53 :fail "lease-not-found") (lease-read 54 [1 1 1])))
(def renewed  (write 60 restore/new-offset [[1 20]] 7))
(def stopped  (nemesis 90 :stop-successor {:panicked []}))

(defn check [& ops]
  (checker/check (restore/restore-checker) {:nodes ["n1"]}
                 (sort-by :time (apply concat ops)) {}))

(defn errors [& ops] (set (keys (:failures (apply check ops)))))

(deftest a-restore
  (let [r (check written restored listed replayed ended renewed stopped
                 ; Its own group moves the successor on, not the old one.
                 (lists 61 0 7 [[2 12 5] [3 13 6]]))]
    (is (= true (:valid? r)))
    (is (= [2 1 1] ((juxt :in-backup :lost :new) r)))
    (is (= {:revision 6, :position 9} (:backup r)))))

(deftest too-little-to-tell
  (is (= :unknown (:valid? (check written restored listed replayed ended stopped))))
  (is (= :unknown (:valid? (check attached restored ended renewed stopped))))
  (doseq [[unasked ops]
          {[["n1" :list 0]]    [written replayed ended]
           [["n1" :watch 0]]   [written listed ended]
           [["n1" :lease-ttl]] [written listed replayed (lease-read 54 [1 1 1])
                                (lease-ttl 53 :fail "deadline")]
           [["n1" :lease-read]] [written listed replayed
                                 (lease-ttl 53 :fail "lease-not-found")]
           [[:lease-attach]]   [(drop 2 written) listed replayed ended]}
          :let [r (apply check restored renewed stopped ops)]]
    (is (= [:unknown unasked] ((juxt :valid? :unasked) r))))
  (testing "a watch that stopped short of the recovery point"
    (is (= [["n1" :watch 0]]
           (:unasked (check written restored listed ended renewed stopped
                            (watch 52 0 5 5 [[5 [[1 11] [2 12]]]])))))))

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

(defn lost-delete
  "A write whose answer was lost, which puts `member` and may have deleted
  member `gone`."
  [start member gone]
  (op 2 start (+ start 0.1) :group-write [0 [[member (+ 50 member)] [gone nil]]] :info nil))

(deftest a-delete-that-may-have-been-in-the-backup
  ; The backup is of revision 8, and 6 and 7 are unknown. The lists lack
  ; member 2.
  (let [gap   (concat attached
                      (write 1 0 [[1 11] [2 12] [5 10]] 5)
                      (write 2.5 0 [[3 13] [1 nil]] 8)
                      (nemesis 2.9 :backup {:revision 8, :position 9})
                      (write 3 0 [[4 14]] 9))
        lost  (lost-delete 2 1 2)
        lacks (fn [& ops]
                (apply errors gap
                       (nemesis 50 :restore {:revision 8, :position 9, :restored true})
                       (lists 51 0 8 [[3 13 8] [5 10 5]])
                       (write 60 restore/new-offset [[1 20]] 9) ops))]
    (is (= #{} (lacks lost)))
    (testing "nothing deleted it"
      (is (= #{:missing} (lacks))))
    (testing "asked for after the backup"
      (is (= #{:missing} (lacks (lost-delete 3 1 2)))))
    (testing "asked for when one revision was left, or none"
      (is (= #{} (lacks (lists 1.5 1 6 []) lost)))
      (is (= #{:missing} (lacks (lists 1.5 1 7 []) lost))))
    (testing "another group's writes have one of the revisions, or both"
      (is (= #{} (lacks lost (write 2 1 [[1 21]] 6) (lists 52 1 8 [[1 21 6]]))))
      (is (= #{:missing} (lacks lost (write 2 1 [[1 21]] 6) (write 2.2 1 [[2 22]] 7)
                                (lists 52 1 8 [[1 21 6] [2 22 7]])))))
    (testing "a replay covers one of the revisions, or both"
      (is (= #{} (lacks lost (watch 52 0 5 6 [[5 [[1 11] [2 12] [5 10]]]]))))
      (is (= #{:missing} (lacks lost (watch 52 0 5 7 [[5 [[1 11] [2 12] [5 10]]]])))))
    (testing "a list has the member at one of the revisions, or both"
      (let [with-it (fn [start revision]
                      (lists start 0 revision [[1 11 5] [2 12 5] [5 10 5]]))]
        (is (= #{} (lacks lost (with-it 2.05 6))))
        (is (= #{:missing} (lacks lost (with-it 2.05 7))))))
    (testing "another voter's list has the member"
      (is (= #{:missing} (lacks lost (lists 52 0 8 [[2 12 5] [3 13 8] [5 10 5]])))))
    (testing "its put was replaced"
      (is (= #{} (lacks (lost-delete 2 3 2))))
      (is (= #{} (lacks (lost-delete 2 6 2) (lost-delete 2.1 3 6)))))
    (testing "its put was replaced only after the backup, or without a revision left"
      (is (= #{:missing} (lacks (lost-delete 2 6 2) (lost-delete 3.2 3 6))))
      (is (= #{:missing} (lacks (lists 1.5 1 6 []) (lost-delete 2 6 2)
                                (lost-delete 2.1 3 6)))))
    (testing "its put isn't there, though nothing replaced it"
      (is (= #{:missing} (lacks (lost-delete 2 6 2))))
      (is (= #{:missing} (lacks (lost-delete 2 5 2))))))
  (testing "every revision in the backup is known, and replayed"
    (is (= #{:missing} (errors written (lost-delete 2.05 1 2) restored
                               (lists 51 0 6 [[3 13 6]]) replayed ended renewed stopped)))))

(deftest writes-that-only-the-successor-places
  (let [other (fn [start] (op 2 start (+ start 0.1) :group-write [1 [[1 21]]] :info nil))
        with  (fn [& ops] (apply errors written restored renewed listed ops))]
    (is (= #{} (with (other 0.7) (lists 52 1 6 [[1 21 4]]))))
    (testing "below what the old cluster had reached before"
      (is (= #{:stale} (with (other 4) (lists 52 1 6 [[1 21 4]])))))
    (testing "where the old cluster put another group's"
      (is (= #{:mismatched} (with (other 0.7) (lists 52 1 6 [[1 21 5]])))))))

(deftest a-successor-that-has-too-much
  (is (contains? (errors written restored renewed (lists 51 0 7 [[2 14 7] [3 13 6]])) :kept))
  ; :stale too, as its first write went to a revision that it had shown.
  (is (= #{:kept :stale} (errors written restored renewed listed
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
                   :stale)))
  (testing "a list of an old group, from before a write of its own"
    (is (= #{:stale} (errors written restored listed renewed
                             (lists 61 0 6 [[2 12 5] [3 13 6]]))))))

(deftest a-lease-of-the-old-cluster
  (is (= #{} (errors written restored listed renewed ended)))
  (is (= #{:lease} (errors written restored listed renewed
                           (lease-ttl 53 :ok [restore/lease-key {:renewals 0, :keys 3}]))))
  (doseq [values [[1 nil 1] [nil nil nil]]]
    (is (= #{:leased-keys} (errors written restored listed renewed
                                   (lease-read 54 values))))))

(deftest recovery-points
  (is (= {:position 12, :revision 9}
         (restore/recovery-point
           "backup source=11 domain=22\nrecovery_point position=12 revision=9 retention_floor=1 root=ab\n")))
  (is (thrown? Exception (restore/recovery-point "nothing"))))
