(ns jepsen.tuplesky.lease
  "Leases (TupleSky's design, Sections 7.1 to 7.3): each Jepsen key is one
  lease, granted once, that holds `attached` keys of its own. Two clients on
  two voters renew it, attach its keys and read it for a while; then it is
  revoked, or left to its TTL, while they watch it end.

  A lease's ending is not an operation, so no register model fits it. What
  the domain promises is checked from the operations' times instead. An
  operation took effect at some moment between its invocation and its
  completion, so every rule below compares an end that is as late as it can
  be with a start that is as early as it can be, and reports only what no
  such moments could explain:

  :resurrected  an operation found the lease alive although it was invoked
                after another had completed that found it ended;
  :early        the lease ended, with nobody having asked to revoke it, less
                than its TTL after the grant or a successful renewal began;
  :torn         one snapshot saw some of the lease's keys and not others,
                or two values where one transaction writes them all;
  :unwritten    a leased key held a value nobody had attached;
  :renewals     the renewals' sequence is not one step for each renewal, in
                an order that fits real time, so a renewal was lost or a
                retried one was counted twice;
  :attached     a revocation deleted, or a read counted, another number of
                keys than were attached;
  :revoked-twice;
  :outlived     the lease was still there at the final reads, long after
                its last renewal.

  Late is allowed, since a new leader arms every lease for its full TTL
  again, so only :outlived bounds it. A lease with no conclusive final read
  makes the result :unknown, and so does a test in which no lease ended by
  its TTL."
  (:require [jepsen [checker :as checker]
                    [generator :as gen]
                    [independent :as independent]
                    [random :as rand]]
            [jepsen.tuplesky [client :as client]
                             [transfer :as transfer]]))

(def attached
  "How many keys each lease holds."
  3)

(def ttls
  "The TTLs a lease is granted with, in seconds. The shortest often passes
  between two renewals and the longest rarely does without a fault."
  [2 5 10])

(def settle-secs
  "How long the final reads wait after the recovery time, which alone may be
  set to nothing: past the longest TTL, for a leader that armed every lease
  again when the last fault healed."
  20)

;; Histories

(defn intervals
  "Each client operation as {:f :key :start :end :type :in :out :error
  :final?}, in the order they were invoked. :in is the invocation's value and
  :out the completion's. One that never completed is :info, and an :info has
  no :end, since it may take effect at any later time."
  [history]
  (let [open (fn [op]
               (let [[k v] (:value op)]
                 {:f (:f op), :key k, :start (:time op), :in v
                  :final? (boolean (:final? op)), :type :info}))
        shut (fn [i op]
               (cond-> (assoc i :type (:type op), :error (:error op))
                 (not= :info (:type op)) (assoc :end (:time op))
                 (= :ok (:type op))      (assoc :out (second (:value op)))))]
    (loop [ops (filter (comp integer? :process) history), at {}, out []]
      (if-let [op (first ops)]
        (if (= :invoke (:type op))
          (recur (rest ops) (assoc at (:process op) (count out)) (conj out (open op)))
          (recur (rest ops) at (update out (at (:process op)) shut op)))
        out))))

(defn- ok? [i] (= :ok (:type i)))

(defn- before?
  "Whether `a` had completed when `b` was invoked."
  [a b]
  (boolean (and (:end a) (< (:end a) (:start b)))))

(defn alive?
  "Whether this operation found the lease alive."
  [i]
  (and (ok? i)
       (case (:f i)
         (:lease-grant :lease-attach :lease-renew :lease-ttl) true
         :lease-read (boolean (some some? (:out i)))
         false)))

(defn not-found?
  "Whether this operation was refused because there was no lease."
  [i]
  (and (= :fail (:type i)) (= "lease-not-found" (:error i))))

(defn- first-by
  "The interval with the least of these times, or nil. An operation comes
  after some one of `is` just when it comes after the first of them to end,
  so this is all that most rules need."
  [time is]
  (when (seq is) (apply min-key time is)))

(defn attached-by
  "The first operation to complete that shows the keys were attached, which
  they stay until the lease ends: an attach, or one that found them all, as
  after an attach whose own outcome isn't known. Nil without one."
  [is]
  (first-by :end (filter (fn [i]
                           (and (ok? i)
                                (case (:f i)
                                  :lease-attach true
                                  :lease-ttl    (= attached (:keys (:out i)))
                                  :lease-read   (every? some? (:out i))
                                  false)))
                         is)))

(defn endings
  "The operations that show the lease had ended when they completed: a
  revocation; one that found no lease although an earlier one had; and a
  read that found no key although they were known to be attached."
  [is]
  (let [found    (first-by :end (filter alive? is))
        attached (attached-by is)]
    (filter (fn [i]
              (or (and (ok? i) (= :lease-revoke (:f i)))
                  (and (not-found? i) found (before? found i))
                  (and (ok? i) (= :lease-read (:f i)) (every? nil? (:out i))
                       attached (before? attached i))))
            is)))

(defn renewal-count
  "How many renewals an operation reports, or nil."
  [i]
  (when (ok? i)
    (case (:f i)
      :lease-renew (:out i)
      :lease-ttl   (:renewals (:out i))
      nil)))

(defn renewal-starts
  "When each renewal that may have happened was invoked, in order."
  [is]
  (vec (sort (map :start (filter #(and (= :lease-renew (:f %)) (not= :fail (:type %))) is)))))

(defn last-renewal
  "The earliest that the last renewal known to have happened by `time` can
  have, or nil without one: when the last acknowledged one was invoked, or,
  where an operation reported n renewals, the nth of the invocations, since
  the last of any n of them came no earlier."
  [is time]
  (let [is     (filter #(<= (:start %) time) is)
        starts (renewal-starts is)
        n      (apply max 0 (keep renewal-count is))
        times  (concat (map :start (filter #(and (ok? %) (= :lease-renew (:f %))) is))
                       (when (<= 1 n (count starts)) [(starts (dec n))]))]
    (when (seq times) (apply max times))))

(defn renewal-errors
  "Where the renewals reported don't fit one step for each renewal."
  [is]
  (let [renews (filter #(= :lease-renew (:f %)) is)
        said   (filter renewal-count is)
        twice  (for [[n same] (group-by :out (filter ok? renews)), :when (< 1 (count same))]
                 {:renewal n, :ops same})
        ; Walk the reports as they were invoked, keeping the highest count
        ; that had been reported by then, which is none at first, and how
        ; many renewals had been asked for by the time each report completed.
        by-end (vec (sort-by :end said))
        back   (loop [bs (sort-by :start said), n 0, top nil, out []]
                 (if-let [b (first bs)]
                   (if (and (< n (count by-end)) (before? (by-end n) b))
                     (recur bs (inc n)
                            (if (or (nil? top) (< (renewal-count top) (renewal-count (by-end n))))
                              (by-end n)
                              top)
                            out)
                     (let [step (if (= :lease-renew (:f b)) 1 0)]
                       (recur (rest bs) n top
                              (if (< (renewal-count b) (+ step (if top (renewal-count top) 0)))
                                (conj out {:first top, :then b})
                                out))))
                   out))
        starts (renewal-starts is)
        extra  (loop [is by-end, asked 0, out []]
                 (if-let [i (first is)]
                   (if (and (< asked (count starts)) (<= (starts asked) (:end i)))
                     (recur is (inc asked) out)
                     (recur (rest is) asked
                            (if (< asked (renewal-count i))
                              (conj out {:op i, :renewals-asked asked})
                              out)))
                   out))]
    (concat twice back extra)))

(defn attached-errors
  "Operations that counted another number of keys than the attaches allow:
  all of them once the keys were known to be attached, all or none while an
  attach may have run, and none before that."
  [is]
  (let [attaches (filter #(and (= :lease-attach (:f %)) (not= :fail (:type %))) is)
        asked    (first-by :start attaches)
        done     (attached-by is)]
    (for [i is
          :let  [n (when (ok? i)
                     (case (:f i)
                       :lease-revoke (:out i)
                       :lease-ttl    (:keys (:out i))
                       nil))]
          :when n
          :let  [allowed (cond (and done (before? done i))                #{attached}
                               (and asked (<= (:start asked) (:end i))) #{0 attached}
                               :else                                    #{0})]
          :when (not (allowed n))]
      {:op i, :allowed allowed})))

(defn read-errors
  "Snapshots that no moment of the lease explains: :torn and :unwritten."
  [is]
  (let [; When each value was first asked to be written.
        written (reduce (fn [m a] (update m (second (:in a)) (fnil min (:start a)) (:start a)))
                        {}
                        (filter #(and (= :lease-attach (:f %)) (not= :fail (:type %))) is))
        reads   (filter #(and (ok? %) (= :lease-read (:f %))) is)]
    {:torn      (remove #(apply = (:out %)) reads)
     :unwritten (remove (fn [r]
                          (every? #(or (nil? %) (<= (written % Long/MAX_VALUE) (:end r)))
                                  (:out r)))
                        reads)}))

(defn analyze
  "What the operations on one lease show: {:errors {kind [...]}, :ended how,
  :after seconds, :final what the final reads found}. :ended is :revoked when
  a revocation may have ended it, :expired when only its TTL can have, and
  nil when nothing saw it end. :after is the most time there can have been
  from the last renewal, or the grant, to the ending."
  [is]
  (let [ends    (endings is)
        end     (first-by :end ends)
        grant   (first (filter #(and (= :lease-grant (:f %)) (not= :fail (:type %))) is))
        revokes (filter #(and (= :lease-revoke (:f %)) (not= :fail (:type %))) is)
        revoked (and end (some #(<= (:start %) (:end end)) revokes))
        ; The TTL ran from no earlier than this.
        anchor  (when (and end grant)
                  (max (:start grant) (or (last-renewal is (:end end)) 0)))
        after   (when anchor (/ (- (:end end) anchor) 1e9))
        final   (filter :final? is)
        errors  {:resurrected
                 (for [i is
                       :when (and end (before? end i)
                                  (or (alive? i) (and (ok? i) (= :lease-revoke (:f i)))))]
                   {:ended end, :alive i})
                 :early
                 (when (and after (not revoked) (< after (:in grant)))
                   [{:ttl (:in grant), :after after, :ended end}])
                 :renewals      (renewal-errors is)
                 :attached      (attached-errors is)
                 :revoked-twice (let [oks (filter ok? revokes)]
                                  (when (next oks) oks))
                 :outlived      (filter alive? final)}
        errors  (merge errors (read-errors is))]
    {:errors (into {} (for [[k es] errors, :when (seq es)] [k (vec (take 5 es))]))
     :ended  (cond revoked :revoked, end :expired)
     :after  after
     :final  (cond (some alive? final)     :alive
                   (some not-found? final) :gone
                   :else                   :unknown)}))

(defn lease-checker
  "Checks every lease in the history: see this namespace's docstring."
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [by-key   (into (sorted-map)
                           (for [[k is] (group-by :key (intervals history))]
                             [k (analyze is)]))
            granted  (into {} (filter (comp :ended val) by-key))
            how      (frequencies (map :ended (vals granted)))
            expired  (keep #(when (= :expired (:ended %)) (:after %)) (vals granted))
            failures (into (sorted-map) (filter (comp seq :errors val) by-key))
            unread   (vec (for [[k a] by-key
                                :when (and (= :unknown (:final a))
                                           (not (transfer/late-key? k)))]
                            k))]
        {:valid?       (cond (seq failures)                        false
                             (or (seq unread) (empty? expired)) :unknown
                             :else                                 true)
         :leases       (count by-key)
         :revoked      (:revoked how 0)
         :expired      (:expired how 0)
         ; From the last renewal, or the grant, to the first operation that
         ; saw the ending.
         :expired-after (when (seq expired) {:min (apply min expired), :max (apply max expired)})
         :no-final-read unread
         :failures      failures}))))

;; Operations

(defn grant  [ttl] {:type :invoke, :f :lease-grant, :value ttl})
(defn attach [_ _] {:type :invoke, :f :lease-attach, :value [attached (rand/long 1000)]})
(defn renew  [_ _] {:type :invoke, :f :lease-renew, :value nil})
(defn revoke [_ _] {:type :invoke, :f :lease-revoke, :value nil})
(defn ttl    [_ _] {:type :invoke, :f :lease-ttl, :value nil})
(defn look   [_ _] {:type :invoke, :f :lease-read, :value attached})

(defn lease-generator
  "One lease's operations: the grant, some use, for every other lease a
  revocation, then reads until its TTL has passed twice over with time to
  spare, so a failover that arms it again is mostly seen to its end.

  A lease that is to be revoked has one of the longer TTLs and is used for
  no longer than that, since a revocation of one that already ran out shows
  nothing. The others are used for 5 to 20 seconds."
  []
  (let [revoked? (zero? (rand/long 2))
        secs     (rand/nth (if revoked? (rest ttls) ttls))]
    (gen/phases
      (gen/once (grant secs))
      (gen/time-limit (if revoked? (+ 1 (rand/long secs)) (+ 5 (rand/long 16)))
                      (gen/mix [attach renew ttl look]))
      (when revoked? (gen/once revoke))
      (gen/time-limit (+ 10 (* 2 secs)) (gen/mix [ttl look])))))

(defn final-reads
  "Reads every lease up to key `last-key`, three times over, so one that a
  read missed is asked about again."
  [first-key last-key]
  (for [_ (range 3)
        k (range first-key (inc last-key))
        f [ttl look]]
    (-> (f nil nil)
        (update :value (partial independent/tuple k))
        (assoc :final? true))))

(defn workload
  "The lease workload. Two clients share a lease, on two voters, so the
  test's clients must be an even number."
  [_opts]
  (let [; The highest lease a generator was made for. A generator may be
        ; made and never used; the final reads then find no such lease.
        used   (atom -1)
        leases (fn [from]
                 (independent/concurrent-generator
                   2
                   (iterate inc from)
                   (fn [k]
                     (when-not (transfer/late-key? k) (swap! used max k))
                     (lease-generator))))]
    {:client          (client/client)
     :checker         (lease-checker)
     :generator       (leases 0)
     :late-generator  (leases transfer/key-offset)
     :final-generator (gen/phases
                        (gen/sleep settle-secs)
                        (delay (final-reads 0 @used)))}))
