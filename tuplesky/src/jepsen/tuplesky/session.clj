(ns jepsen.tuplesky.session
  "Sessions and how they end (TupleSky's design, Section 9.2): each Jepsen
  key is one session that two clients on two voters share, and one register
  that it writes. The session is used for a while. Then an operator revokes
  it with `coordctl session revoke` while it is still in use, or its
  credential runs out, and the clients go on asking.

  The clients read the register through sessions of their own too, which
  nothing ends, so an effect that a session had after its end is seen even
  when the session was told that it was refused. The checker reports:

  :after-revocation  a session's write was acknowledged although it was
                     invoked after a revocation had completed, or its read
                     was, more than `staleness-secs` after. A session refused
                     while its credential was good shows that a revocation
                     whose own outcome isn't known had completed;
  :after-expiry      an operation was acknowledged although its credential
                     had run out when it was invoked;
  :effect            a read found a write that was invoked after either end;
  :refused-early     a session was refused as ended, with nobody having
                     asked to revoke it, although its credential had more
                     than `uncertainty-secs` left;
  :unwritten         a read found a value that was never written, or whose
                     write had failed or was not yet invoked;
  :stale             a read missed a write that was known to have happened
                     before it, as its answer or an earlier read says, or
                     found one that an earlier read had seen replaced.

  A credential's end is read from this node's clock, which also dates the
  credentials, and compared with `margin-secs` to spare. A register with no
  final read makes the result :unknown, and so does a test that didn't see
  a session refused after each kind of end."
  (:require [clojure.string :as str]
            [jepsen [checker :as checker]
                    [client :as jc]
                    [control :as c]
                    [generator :as gen]
                    [independent :as independent]
                    [random :as rand]]
            [jepsen.tuplesky [client :as client]
                             [db :as db]
                             [transfer :as transfer]]))

(def staleness-secs
  "How long a voter that hasn't applied a revocation may still answer reads
  for the session: the domain's max_policy_staleness_millis."
  5)

(def uncertainty-secs
  "How long before its end a credential may already be refused: the error a
  voter allows its own clock, taken against the credential."
  5)

(def margin-secs
  "What a comparison with a clock allows: credentials are dated in whole
  seconds."
  1)

(def revoke-secs
  "How long a client goes on asking for a revocation before it calls the
  outcome unknown."
  30)

(def endings
  "How a session may end: the lifetime of its credential in seconds, and
  whether it is revoked before that."
  [[3600 true] [3600 true] [20 true] [10 false] [20 false]])

;; Histories

(defn operations
  "Each client operation as {:f :start :end :type :key :session :value :left
  :final? :error}, in the order they were invoked. :value is what a write
  wrote or a read found. :left is how many seconds the credential had when
  the operation began and ended. One that isn't known to have ended, or to
  have had no effect, has no :end, but :seen is when it was given up."
  [history]
  (loop [ops (filter (comp integer? :process) history), at {}, out []]
    (if-let [op (first ops)]
      (let [[k v] (:value op)
            session? (contains? #{:session-write :session-read} (:f op))]
        (if (= :invoke (:type op))
          (recur (rest ops)
                 (assoc at (:process op) (count out))
                 (conj out {:f (:f op), :key k, :start (:time op), :type :info
                            :final? (boolean (:final? op))
                            :value (if session? (:value v) v)}))
          (recur (rest ops) at
                 (update out (at (:process op))
                         (fn [o]
                           (cond-> (assoc o :type (:type op), :error (:error op), :seen (:time op)
                                            :left (:left op))
                             (not= :info (:type op)) (assoc :end (:time op))
                             (= :ok (:type op))      (assoc :value (if session? (:value v) v))))))))
      out)))

(defn- ok? [o] (= :ok (:type o)))

(defn- before?
  "Whether `a` had completed, `secs` before `b` was invoked."
  ([a b] (before? a b 0))
  ([a b secs]
   (boolean (and a (:end a) (< (+ (:end a) (* 1e9 secs)) (:start b))))))

(defn- first-by [time os]
  (when (seq os) (apply min-key time os)))

(defn refused?
  "Whether an operation was refused because its session has ended: at the
  bind, or on a connection that was already bound."
  [{:keys [type error]}]
  (and (not= :ok type)
       (string? error)
       (or (str/includes? error "bind refused") (= "notadmitted" error))))

(defn- expired? [o] (boolean (some-> (:left o) first (< (- margin-secs)))))

(defn- good?
  "Whether a credential had so long left when the operation ended that no
  voter could take it for expired."
  [o]
  (boolean (some-> (:left o) second (> (+ uncertainty-secs margin-secs)))))

(defn stale-reads
  "Reads that missed a write known to have happened before them. A write
  had happened when it was answered, or when a read had found it. It was
  replaced by the time that a later read found something else."
  [writes reads]
  (let [by-value (into {} (map (juxt :value identity) writes))
        ; Each write known to have happened, and by when.
        done     (reduce (fn [m [v end]] (update m v (fnil min end) end))
                         {}
                         (concat (for [w writes, :when (ok? w)] [(:value w) (:end w)])
                                 (for [r reads, :when (by-value (:value r))] [(:value r) (:end r)])))
        ; When each was first known to have been replaced.
        replaced (reduce (fn [m [v r]] (update m v (fnil min (:end r)) (:end r)))
                         {}
                         (for [[v end] done, r reads
                               :when (and (not= v (:value r)) (< end (:start r)))]
                           [v r]))]
    (for [r reads
          :let  [v     (:value r)
                 w     (by-value v)
                 newer (some (fn [[v' end]]
                               (when (and (< end (:start r))
                                          (or (nil? v) (before? w (by-value v'))))
                                 (by-value v')))
                             done)]
          :when (or newer (< (replaced v Long/MAX_VALUE) (:start r)))]
      {:read r, :missed (or newer :one-that-replaced-it)})))

(defn analyze
  "What the operations of one key show: {:errors {kind [...]}, :ended how,
  :read? whether a final read found the register}. :ended is :revoked or
  :expired when the session worked first and was refused after that end."
  [os]
  (let [in-session (filter #(#{:session-write :session-read} (:f %)) os)
        writes     (filter #(= :session-write (:f %)) os)
        reads      (filter #(and (ok? %) (#{:session-read :read} (:f %))) os)
        by-value   (into {} (map (juxt :value identity) writes))
        revokes    (filter #(and (= :session-revoke (:f %)) (not= :fail (:type %))) os)
        asked      (first-by :start revokes)
        refusals   (filter refused? in-session)
        answered   (first-by :end (filter ok? revokes))
        ; Shown by its answer, or by the first refusal that only it explains.
        revoked    (first-by :end (concat (filter ok? revokes)
                                          (for [o refusals
                                                :when (and asked (:seen o) (good? o)
                                                           (<= (:start asked) (:seen o)))]
                                            {:end (:seen o)})))
        allowed    {:session-write 0, :session-read (+ staleness-secs margin-secs)}
        worked?    (some ok? in-session)
        errors
        {:after-revocation (filter #(and (ok? %) (before? revoked % (allowed (:f %)))) in-session)
         :after-expiry     (filter #(and (ok? %) (expired? %)) in-session)
         :effect           (for [r reads
                                 :let  [w (by-value (:value r))]
                                 :when (and w (or (before? revoked w) (expired? w)))]
                             {:read r, :write w})
         :refused-early    (filter #(and (good? %)
                                         ; One without an :end had none that
                                         ; is known, so any later request to
                                         ; revoke may explain it.
                                         (not (and asked (or (nil? (:end %))
                                                             (<= (:start asked) (:end %))))))
                                   refusals)
         :unwritten        (for [r reads
                                 :let  [v (:value r), w (by-value v)]
                                 :when (and v (or (nil? w) (= :fail (:type w))
                                                  (< (:end r) (:start w))))]
                             {:read r, :write w})
         :stale            (stale-reads writes reads)}]
    {:errors (into {} (for [[k es] errors, :when (seq es)] [k (vec (take 5 es))]))
     :ended  (cond (not worked?)                      nil
                   (some #(before? revoked %) refusals) :revoked
                   (and (not asked)
                        (some expired? refusals))     :expired)
     ; From a completed revocation to the last answer the session got.
     :late   (when-let [ends (and answered
                                  (seq (keep #(when (and (ok? %) (before? answered %)) (:start %))
                                             in-session)))]
               (/ (- (apply max ends) (:end answered)) 1e9))
     :read?  (boolean (some #(and (:final? %) (= :read (:f %))) reads))}))

(defn session-checker
  "Checks every session in the history: see this namespace's docstring."
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [os       (operations history)
            by-key   (into (sorted-map)
                           (for [[k os] (group-by :key os)] [k (analyze os)]))
            how      (frequencies (keep :ended (vals by-key)))
            failures (into (sorted-map) (filter (comp seq :errors val) by-key))
            unread   (vec (for [[k a] by-key
                                :when (not (or (:read? a) (transfer/late-key? k)))]
                            k))
            revokes  (filter #(= :session-revoke (:f %)) os)]
        {:valid?         (cond (seq failures)                           false
                               (or (seq unread) (not (:revoked how))
                                   (not (:expired how)))                :unknown
                               :else                                    true)
         :sessions       (count by-key)
         ; Sessions that worked, and then were refused for this.
         :revoked        (:revoked how 0)
         :expired        (:expired how 0)
         :revocations    (frequencies (map :type revokes))
         ; The longest that a revoked session still had a read answered.
         :longest-after-revocation (apply max 0 (keep :late (vals by-key)))
         :refusals       (count (filter refused? os))
         :no-final-read  unread
         :failures       failures}))))

;; The client

(defn revoke!
  "Asks the voters, one after another, to revoke the session `id` until one
  has. Returns [type why]: a voter that doesn't lead has done nothing, but
  one that gave up, or gave no answer, may yet have."
  [test id]
  (let [deadline (+ (System/nanoTime) (long (* 1e9 revoke-secs)))]
    (loop [nodes (cycle (:nodes test)), maybe nil]
      (let [node        (first nodes)
            [code text] (try (get (c/on-nodes test [node]
                                              (fn [test node]
                                                (db/revoke-session! (db/voter test node) id)))
                                  node)
                             (catch Exception e [nil (str e)]))
            maybe       (if (and (= 1 code) (not (str/includes? text "may still happen")))
                          maybe
                          text)]
        (cond (= 0 code)                       [:ok nil]
              (< deadline (System/nanoTime)) (if maybe [:info maybe] [:fail text])
              :else (do (Thread/sleep 200)
                        (recur (rest nodes) maybe)))))))

(defn- left
  "How many seconds a credential has now."
  [{:keys [issued lifetime]}]
  (- (+ issued lifetime) (/ (System/currentTimeMillis) 1e3)))

(defrecord Client [inner]
  jc/Client
  (open! [this test node]
    (assoc this :inner (jc/open! inner test node)))

  (setup! [this test])

  (invoke! [this test op]
    (case (:f op)
      :session-revoke
      (let [[k _] (:value op)]
        (if-let [id (:value (client/exchange! test (:shim inner) {:f "session-id", :key k}))]
          (let [[type why] (revoke! test id)]
            (cond-> (assoc op :type type)
              why (assoc :error why)))
          (do (client/stop-shim! (:shim inner))
              (assoc op :type :fail, :error :shim-unresponsive, :end-process? true))))

      (:session-write :session-read)
      (let [session (:session (second (:value op)))
            start   (left session)
            done    (jc/invoke! inner test op)]
        (assoc done :left [start (left session)]))

      (jc/invoke! inner test op)))

  (teardown! [this test])

  (close! [this test]
    (jc/close! inner test)))

;; Operations

(defn- revoke [_ _] {:type :invoke, :f :session-revoke, :value nil})
(defn- look   [_ _] {:type :invoke, :f :read, :value nil})

(defn session-generator
  "One session's operations: 5 to 15 seconds of use, its end, during which
  the use goes on, and 8 seconds more. `credential!` returns the session's
  credential, given its lifetime when it is first asked."
  [credential! values]
  (let [[lifetime revoked?] (rand/nth endings)
        write (fn [_ _] {:type :invoke, :f :session-write
                         :value {:session (credential! lifetime), :value (swap! values inc)}})
        read  (fn [_ _] {:type :invoke, :f :session-read
                         :value {:session (credential! lifetime)}})
        used  (+ 5 (rand/long 11))
        use   #(gen/mix [write read look])]
    (gen/phases
      (gen/once write)
      (gen/time-limit used (use))
      (if revoked?
        (gen/time-limit 5 [(gen/once revoke) (use)])
        (gen/time-limit (max 1 (- (+ lifetime margin-secs) used)) (use)))
      (gen/time-limit 8 (use)))))

(defn final-reads
  "Reads every register, and through every session, three times over, so
  that a voter that was down when a session ended is asked too."
  [credentials]
  (for [_       (range 3)
        [k s]   (sort-by key credentials)
        [f v]   [[:read nil] [:session-read {:session s}]]]
    {:type :invoke, :f f, :value (independent/tuple k v), :final? true}))

(defn workload
  "The session workload. Two clients share a session, on two voters, so the
  test's clients must be an even number."
  [_opts]
  (let [values      (atom 0)
        credentials (atom (sorted-map))
        credential! (fn [k lifetime]
                      (get (swap! credentials update k
                                  #(or % {:issued   (quot (System/currentTimeMillis) 1000)
                                          :lifetime lifetime}))
                           k))
        sessions    (fn [from]
                      (independent/concurrent-generator
                        2
                        (iterate inc from)
                        (fn [k] (session-generator (partial credential! k) values))))]
    {:client          (Client. (client/client))
     :checker         (session-checker)
     :generator       (sessions 0)
     :late-generator  (sessions transfer/key-offset)
     :final-generator (delay (final-reads @credentials))}))
