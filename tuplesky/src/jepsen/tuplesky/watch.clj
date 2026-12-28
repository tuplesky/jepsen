(ns jepsen.tuplesky.watch
  "Watch replay and compaction (TupleSky's design, Sections 6.4 and 6.8).

  A group is a set of keys that one transaction writes several of and one
  watch covers. Every client writes groups, lists them, watches them for a
  while from the voter it is bound to, and now and then compacts the
  domain's history. A watch goes on where the last one on the same voter
  and group ended, as an informer's does, so each voter's watches together
  should make one gap-free sequence through every fault. When its start was
  compacted, the next one lists the group first and starts after the list.
  One watch in four starts at any earlier revision instead: it gets history
  again that other watches had, or is refused when that was compacted.

  Every value is written once, so an event names the write it came from.
  The domain promises:

  :unwritten    each batch is one whole write, which had been invoked and
                did not fail (a deletion of a key that wasn't there has no
                event);
  :deletions    a write's deletion of a key that was there has its event,
                and one of a key that wasn't has none;
  :twice        no write has two revisions;
  :mismatched   a revision has the same events for every watch and list, and
                for the write that was answered with it;
  :disordered   a watch's batches come in revision order, between its start
                and the revision it says it is complete through;
  :missed       a watch gave every change of its group in that range;
  :stale        revisions fit real time: a list holds everything completed
                before it was asked for, and a write's revision is above it;
  :bad-list     a list holds each key's newest version at its revision,
                unless writes of unknown outcome explain what it lacks;
  :compacted    a watch is refused as compacted only when a compaction above
                its start had been asked for;
  :violation    a watch's messages keep to the protocol;
  :unreached    after the last fault, each voter's watch of each group
                reaches the last change of the group that anything had shown
                by then.

  A watch from below a completed compaction may still be served, since a
  voter answers from what it has applied; it then has to be complete like
  any other. The result is :unknown when a voter gave no conclusive final
  watch of some group, and when nothing was watched or compacted."
  (:require [clojure.set :as set]
            [clojure.string :as str]
            [jepsen [checker :as checker]
                    [client :as jclient]
                    [generator :as gen]
                    [random :as rand]]
            [jepsen.tuplesky [client :as client]
                             [lost :as lost]
                             [transfer :as transfer]]))

(def groups
  "How many groups there are."
  3)

(def members
  "How many keys a group has."
  32)

(def settle-secs
  "How long the final watches wait after the recovery time, which alone may
  be set to nothing."
  20)

;; Client

(defn note-revision
  "Records in `seen` the highest revision an answer named."
  [seen op]
  (when (= :ok (:type op))
    (let [v (:value op)
          r (case (:f op)
              :group-write (second v)
              :group-list  (:revision (second v))
              :group-watch (:through (second v))
              nil)]
      (when r (swap! seen max r)))))

(defn advance
  "The position after a watch: past what it was complete through, or none
  when its start was compacted. Another client on the same voter may have
  moved on meanwhile, and the position never goes back."
  [position {:keys [from through closed]}]
  (if (= "compacted" closed)
    (when (and position (< from position)) position)
    (max (or position 0) (inc through))))

(defrecord WatchClient [client node positions seen floor]
  jclient/Client
  (open! [this test node]
    (assoc this :client (jclient/open! client test node), :node node))

  (setup! [this test])

  (invoke! [_ test op]
    (let [run (fn [op]
                (let [op (assoc (jclient/invoke! client test op) :node node)]
                  (note-revision seen op)
                  op))]
      (case (:f op)
        :compact
        ; Somewhere between the last compaction asked for and the newest
        ; revision seen.
        (let [low    @floor
              target (+ low (long (* (:value op) (- @seen low))))]
          (if (< low target)
            (do (swap! floor max target)
                (run (assoc op :value target)))
            (assoc op :type :fail, :error :nothing-to-compact)))

        :group-watch
        (let [[k {:keys [ms rewind]}] (:value op)
              at       [node k]
              position (@positions at)
              listed   (when-not position
                         (run (assoc op :f :group-list, :value [k nil])))]
          (if (and listed (not= :ok (:type listed)))
            (merge op
                   {:type :fail, :error [:list (:error listed)]}
                   (select-keys listed [:end-process?]))
            (let [start (or position (inc (:revision (second (:value listed)))))
                  from  (if rewind
                          (inc (long (* rewind (dec start))))
                          start)
                  op'   (run (assoc op :value [k {:from from, :ms ms}]))
                  out   (second (:value op'))]
              (when (and (= :ok (:type op')) (= from start))
                (swap! positions update at advance out))
              (cond-> op'
                (and listed (= :ok (:type op')))
                (assoc :value [k (assoc out :listed (second (:value listed)))])))))

        (run op))))

  (teardown! [this test])

  (close! [this test]
    (jclient/close! client test)))

;; Histories

(defn operations
  "Each client operation as {:f :key :start :end :type :in :out :error
  :node :final?}, in the order they were invoked. :in is the invocation's value,
  :out the completion's, whatever its type. One that never completed is
  :info. An :info has no :end, since it may take effect at any later time."
  [history]
  (let [part (fn [op] (if (= :compact (:f op)) [nil (:value op)] (:value op)))
        open (fn [op]
               (let [[k v] (part op)]
                 {:f (:f op), :key k, :start (:time op), :in v
                  :final? (boolean (:final? op)), :type :info}))
        shut (fn [i op]
               (cond-> (assoc i :type (:type op), :node (:node op)
                              :out (second (part op)))
                 (:error op) (assoc :error (:error op))
                 (not= :info (:type op)) (assoc :end (:time op))))]
    (loop [ops (filter (comp integer? :process) history), at {}, out []]
      (if-let [op (first ops)]
        (if (= :invoke (:type op))
          (recur (rest ops) (assoc at (:process op) (count out)) (conj out (open op)))
          (recur (rest ops) at (update out (at (:process op)) shut op)))
        out))))

(defn- ok? [o] (= :ok (:type o)))

(defn- end-of [o] (:end o Long/MAX_VALUE))

(defn lists
  "The lists among `ops`, those that a watch made first included, each as
  the operation with the list as its :out."
  [ops]
  (for [o ops
        :when (ok? o)
        :let  [l (case (:f o)
                   :group-list  (:out o)
                   :group-watch (:listed (:out o))
                   nil)]
        :when l]
    (assoc o :f :group-list, :out l)))

(defn- brief
  "An operation for a report, without the bulk of what it returned."
  [o]
  (cond-> (dissoc o :in)
    (map? (:out o)) (update :out #(-> (dissoc % :listed)
                                      (cond-> (:batches %) (update :batches count))
                                      (cond-> (:items %) (update :items count))))))

(defn- writes-by-value
  "Each write of a group under every value that it puts."
  [ops]
  (into {} (for [w ops, :when (= :group-write (:f w)), [_ v] (:in w), :when v]
             [v w])))

(defn- fits-write?
  "Whether a revision's events are the write's: all of its puts, and none
  but its deletions besides."
  [events w]
  (let [puts    (set (filter second (:in w)))
        deletes (set (remove second (:in w)))
        events' (set events)]
    (and (= (count events) (count events'))
         (set/subset? puts events')
         (set/subset? (set/difference events' puts) deletes))))

(defn- covered?
  "Whether these ranges of revisions, as [from through], together hold every
  one from `a` to `b`."
  [ranges a b]
  (loop [a a, ranges (sort ranges)]
    (cond (< b a) true
          (or (empty? ranges) (< a (ffirst ranges))) false
          :else (recur (max a (inc (second (first ranges)))) (rest ranges)))))

(defn deletion-errors
  "Batches whose deletions don't fit what was there. Whether a member was
  there is known when watches cover every revision since its last known
  change, or since the group had none: an unseen write may have changed it
  otherwise. `events` are the group's known changes, by revision, and `at`
  its writes."
  [events at watches]
  (let [ranges  (for [{{:keys [from through]} :out} watches, :when (<= from through)]
                  [from through])
        watched (set (mapcat #(map first (:batches (:out %))) watches))]
    (loop [rs (sort (keys events)), was {}, out []]
      (if-let [r (first rs)]
        (let [es (events r)
              bad (when (watched r)
                    (for [[m v] (:in (at r))
                          :when (nil? v)
                          :let  [[r' v'] (was m [0 nil])
                                 event?  (boolean (some #{[m nil]} es))]
                          :when (and (not= event? (some? v'))
                                     (covered? ranges (inc r') (dec r)))]
                      {:revision r, :member m, :before [r' v'], :event event?}))]
          (recur (rest rs) (reduce (fn [was [m v]] (assoc was m [r v])) was es) (into out bad)))
        out))))

(defn placed
  "What the group's history says of each revision, and where the writes
  went: {:events {revision events}, :revision {write revision}, :watched
  ranges, :lists, :unplaced writes, :errors}. A revision that no watch covered has the events of its
  write, as its answer or a list names it. :unplaced are the writes that may
  have taken effect at a revision that nothing names. :watched are the ranges
  of revisions, as [from through], whose every change a watch gave."
  [ops]
  (let [by-value (writes-by-value ops)
        batches  (for [o ops, :when (and (ok? o) (= :group-watch (:f o)))
                       [r events] (:batches (:out o))]
                   [r events o])
        ; Batches first: they say which deletions had an effect.
        [events mismatched]
        (reduce (fn [[seen bad] [r events o]]
                  (let [events (vec events), had (seen r)]
                    (cond (nil? had)      [(assoc seen r events) bad]
                          (= (frequencies had) (frequencies events)) [seen bad]
                          :else [seen (conj bad {:revision r, :events had, :then events
                                                 :op (brief o)})])))
                [{} []]
                batches)
        named    (for [[r es] events]
                   [r es (some (fn [[_ v]] (when v (by-value v))) es)])
        unwritten (concat
                    (for [[r es w] named
                          :when (or (nil? w) (= :fail (:type w)) (not (fits-write? es w)))]
                      {:revision r, :events es, :write w})
                    ; Seen before it was asked for.
                    (for [[r es o] batches
                          :let [w (some (fn [[_ v]] (when v (by-value v))) es)]
                          :when (and w (< (end-of o) (:start w)))]
                      {:revision r, :write w, :op (brief o)}))
        answered (for [w ops, :when (and (ok? w) (= :group-write (:f w)))] [(:out w) w])
        wrong    (for [[r w] answered, :let [es (events r)]
                       :when (and es (not (fits-write? es w)))]
                   {:revision r, :events es, :write w})
        items    (for [l (lists ops), [m v r] (:items (:out l))] [m v r l])
        ; A listed version of a write: its value and its revision.
        alien    (for [[m v r l] items
                       :let  [w (by-value v)]
                       :when (or (nil? w) (= :fail (:type w)) (< (end-of l) (:start w))
                                 (not (some #{[m v]} (:in w))))]
                   {:revision r, :item [m v], :write w, :op (brief l)})
        places   (concat (for [[r _ w] named, :when w] [w r])
                         (for [[r w] answered] [w r])
                         (for [[_ v r _] items, :let [w (by-value v)], :when w] [w r]))
        by-write (reduce (fn [m [w r]] (update m w (fnil conj #{}) r)) {} places)
        at       (reduce (fn [m [w r]] (update m r (fnil conj #{}) w)) {} places)
        changes  (merge (into {} (for [[w r] places] [r (vec (:in w))])) events)]
    {:events   changes
     :unplaced (remove #(or (= :fail (:type %)) (by-write %))
                       (filter #(= :group-write (:f %)) ops))
     :revision (into {} (for [[w rs] by-write] [w (apply min rs)]))
     :watched  (for [o ops
                     :when (and (ok? o) (= :group-watch (:f o)))
                     :let  [{:keys [from through]} (:out o)]
                     :when (<= from through)]
                 [from through])
     :lists    (lists ops)
     :at       (into (sorted-map) (for [[r ws] at] [r (first ws)]))
     :errors   {:mismatched (concat mismatched wrong
                                    (for [[r ws] at, :when (next ws)]
                                      {:revision r, :writes ws}))
                :deletions  (deletion-errors
                              changes (comp first at)
                              (filter #(and (ok? %) (= :group-watch (:f %))) ops))
                :unwritten  (concat unwritten alien)
                :twice      (for [[w rs] by-write, :when (next rs)]
                              {:write w, :revisions rs})}}))

(defn watch-errors
  "What one group's watches got wrong by themselves: :disordered, :missed
  and :violation. `at` maps the group's known revisions to their writes."
  [at watches]
  (let [revisions (into (sorted-set) (keys at))]
    (reduce
      (fn [errors {:keys [out] :as o}]
        (let [{:keys [from through batches closed]} out
              got    (map first batches)
              missed (when (<= from through)
                       (remove (set got) (subseq revisions >= from <= through)))]
          (cond-> errors
            (not (and (or (empty? got) (apply < got))
                      (every? #(<= from % through) got)))
            (update :disordered conj (assoc (brief o) :revisions (vec (take 50 got))))

            (seq missed)
            (update :missed conj (assoc (brief o) :missed (vec (take 20 missed))))

            (and closed (str/starts-with? closed "violation"))
            (update :violation conj (brief o)))))
      {}
      watches)))

(defn- last-known
  "A member's last known change at or below a revision, as [revision value],
  of those that `pred` holds for."
  [changes m revision pred]
  (first (filter pred (rsubseq (changes m (sorted-map)) <= revision))))

(defn- possible-revisions
  "A function of a group's unplaced write: the revisions that it may have had,
  given those `taken` by any known write, and those `reached` by when. No watch
  of the group covers one, nor had the domain reached it before the write was
  asked for. Every list from there on has what it changed in that version or a
  later one, unless something deleted it."
  [{:keys [unplaced watched lists]} changes taken reached]
  (let [free     (vec (remove (fn [r] (or (taken r) (some (fn [[a b]] (<= a r b)) watched)))
                              (range 1 (inc (reduce max 0 (map (comp :revision :out) lists))))))
        lists    (for [{{:keys [revision items]} :out} lists]
                   [revision (into {} (for [[m _ r] items] [m r]))])
        deleters (frequencies (for [w unplaced, [m v] (:in w), :when (nil? v)] m))]
    (memoize
      (fn [w]
        (let [before (reduce max 0 (for [[t r] reached, :when (< t (:start w))] r))
              ; Where a list shows that it didn't happen.
              ruled  (distinct
                       (for [[revision held] lists
                             [m v] (:in w)
                             :let  [r (cond (held m) (held m)
                                            ; Another one may have deleted it.
                                            (and v (not (deleters m)))
                                            (or (first (last-known changes m revision
                                                                   (comp nil? second)))
                                                0))]
                             :when r]
                         [r revision]))]
          (remove (fn [r] (or (<= r before) (some (fn [[a b]] (<= a r b)) ruled))) free))))))

(defn- unexplained
  "The absences, of lists at one revision, that no unplaced writes explain. If
  any explain each one but none explain all, it is every one. `groups` have
  their lists at the revision as :at-once, and an absence is [group member
  revision], where that is the last one that the member was there at. See
  jepsen.tuplesky.lost."
  [groups revision absences]
  (let [writes     (for [{:keys [id at-once unplaced possible]} groups
                         :let  [held (for [l at-once] (set (map first (:items (:out l)))))]
                         :when (seq held)
                         w     unplaced
                         :let  [revisions (filter #(<= % revision) (possible w))]
                         :when (seq revisions)]
                     {:id        w
                      :revisions revisions
                      :deletes   (set (for [[m v] (:in w), :when (nil? v)] [id m]))
                      :puts      (for [[m v] (:in w)
                                       :when (and v (not-every? #(% m) held))]
                                   [id m])})
        changes    (into {} (map (juxt :id :changes)) groups)
        deleted    (fn [[id m]]
                     (first (last-known (changes id) m revision (comp nil? second))))
        explained? (fn [absences]
                     (lost/explained? writes deleted (for [[id m r] absences] [[id m] r])))]
    (or (seq (remove (comp explained? list) absences))
        (when-not (explained? absences) absences))))

(defn list-errors
  "Lists that don't hold each member once, in its newest version at their
  revision, as far as the writes with a known revision say. Members may be
  absent because unplaced writes deleted them, where the history leaves room
  for that: what the lists of one revision lack, whatever their groups, has to
  be explained together. The `groups` are the domain's, as `placed` returns
  them, each with the lists to check as :check. `reached` is what the domain
  had reached by when."
  [groups reached]
  (let [taken  (into #{} (mapcat (comp keys :events)) groups)
        groups (for [[id {:keys [events] :as g}] (map-indexed vector groups)
                     ; Member to its changes, by revision.
                     :let [changes (reduce (fn [m [r es]]
                                             (reduce (fn [m [k v]]
                                                       (update m k (fnil assoc (sorted-map)) r v))
                                                     m es))
                                           {}
                                           events)]]
                 (assoc g
                        :id       id
                        :changes  changes
                        :possible (possible-revisions g changes taken reached)
                        ; The last revision where a list has a member's version.
                        :lasting  (reduce (fn [m [k r revision]]
                                            (update m [k r] (fnil max 0) revision))
                                          {}
                                          (for [{:keys [out]} (:lists g), [k _ r] (:items out)]
                                            [k r (:revision out)]))))
        at     (group-by (comp :revision :out :list)
                         (for [{:keys [id changes lasting check]} groups
                               l check
                               :let [{:keys [revision items]} (:out l)
                                     held (into {} (for [[m v r] items] [m [r v]]))
                                     due  (for [m (keys changes)
                                                :let  [[r v] (last-known changes m revision any?)]
                                                :when r]
                                            [m r v])]]
                           {:id id
                            :list l
                            :absent (for [[m r v] due, :when (and v (not (held m)))]
                                      [id m (max r (lasting [m r] 0))])
                            :bad (concat
                                   (for [[m n] (frequencies (map first items)), :when (< 1 n)] m)
                                   (for [[m [r _]] held, :when (< revision r)] m)
                                   (for [[m r v] due
                                         :let  [[r' _] (held m)]
                                         :when (and r' (or (< r' r) (and (nil? v) (= r' r))))]
                                     m))}))]
    (for [[revision ls] at
          :let [here   (group-by :id ls)
                absent (seq (distinct (mapcat :absent ls)))
                wrong  (when absent
                         (set (unexplained (for [{:keys [id] :as g} groups]
                                             (assoc g :at-once (map :list (here id))))
                                           revision absent)))]
          {:keys [list absent bad]} ls
          :let [bad (concat bad (map second (filter wrong absent)))]
          :when (seq bad)]
      (assoc (brief list) :members (vec (take 10 bad))))))

;; What real time says of revisions. Every answer names a revision that the
;; domain had reached; a list asked for later is at or above it, and a write
;; asked for later is above it.

(defn reached
  "The revisions that these operations' answers show the domain to have
  reached, over every group, as [time revision operation]."
  [ops]
  (concat (for [l (lists ops)] [(:end l) (:revision (:out l)) l])
          (for [o ops, :when (and (ok? o) (= :group-write (:f o)))]
            [(:end o) (:out o) o])
          (for [o ops, :when (and (ok? o) (= :group-watch (:f o)))]
            [(:end o) (:through (:out o)) o])))

(defn writes-asked
  "For each write, by the revision where it is known to have gone, the highest
  one that the domain can have reached before it was asked for, as [time
  revision operation]."
  [revision]
  (for [[w r] revision] [(:start w) (dec r) w]))

(defn behind
  "The operations in `asked` with a revision below one that `reached` has from
  before they were asked for."
  [reached asked]
  (loop [asked (sort-by first asked), reached (sort-by first reached), top nil, out []]
    (if-let [[start r o] (first asked)]
      (let [[end r' :as a] (first reached)]
        (if (and a (< end start))
          (recur asked (rest reached) (if (or (nil? top) (< (second top) r')) a top) out)
          (recur (rest asked) reached top
                 (if (and top (< r (second top)))
                   (conj out {:reached (second top), :by (brief (last top)), :op (brief o)})
                   out))))
      out)))

(defn stale
  "Operations whose revision doesn't fit real time. `revision` is where each
  write is known to have gone, over every group: revisions are the
  domain's."
  [ops revision]
  (behind (reached ops)
          ; A list made by a watch started no earlier than the watch did.
          (concat (for [l (lists ops)] [(:start l) (:revision (:out l)) l])
                  (writes-asked revision))))

(defn shared-revisions
  "Writes to different groups at one revision, given what is known of each
  group: revisions are the domain's, and every write is a transaction of its
  own that changes something."
  [placed]
  (for [[r ws] (->> (for [p placed, [w r] (:revision p)] [r w])
                    (group-by first)
                    (sort-by key))
        :let  [ws (map second ws)]
        :when (next (distinct (map :key ws)))]
    {:revision r, :writes (vec ws)}))

(defn compaction-errors
  "Watches refused as compacted with no compaction above their start asked
  for. One that never completed may have been for any revision."
  [ops]
  (let [compactions (filter #(and (= :compact (:f %)) (not= :fail (:type %))) ops)]
    (for [o ops
          :when (and (= :group-watch (:f o)) (ok? o) (= "compacted" (:closed (:out o))))
          :when (not-any? #(and (<= (:start %) (:end o))
                                (or (not (integer? (:out %))) (< (:from (:out o)) (:out %))))
                          compactions)]
      (brief o))))

(defn last-change
  "The group's highest revision with a change that an operation completed
  before `time` showed: a write's answer, a list or a watch."
  [ops time]
  (->> (for [o ops, :when (and (ok? o) (< (:end o) time))]
         (concat (case (:f o)
                   :group-write [(:out o)]
                   :group-watch (map first (:batches (:out o)))
                   nil)
                 (for [l (lists [o]), [_ _ r] (:items (:out l))] r)))
       (apply concat)
       (reduce max 0)))

(defn final-state
  "How a voter's final watches of a group ended up: :reached its last change,
  :unreached when none did although one was open for its whole time, or was
  ended by the voter without getting anywhere, or :unknown. One that ended
  where it began says nothing of having reached that: its start is where an
  earlier watch ended."
  [last-change watches]
  (let [outs     (map :out (filter ok? watches))
        nowhere? (fn [{:keys [from through closed]}] (and closed (< through from)))
        there?   (fn [{:keys [through]}] (<= last-change through))]
    (cond (some #(and (there? %) (not (nowhere? %))) outs) :reached
          (some (fn [{:keys [closed] :as out}]
                  (and (not (there? out))
                       (or (nil? closed)
                           (and (nowhere? out) (not (#{"lost" "compacted"} closed))))))
                outs)                                      :unreached
          :else                                            :unknown)))

(defn watch-checker
  "Checks every group's watches in the history: see this namespace's
  docstring."
  []
  (reify checker/Checker
    (check [_ test history _opts]
      (let [ops       (operations history)
            by-group  (group-by :key (remove #(= :compact (:f %)) ops))
            places    (into {} (for [[k ops] by-group] [k (placed ops)]))
            revision  (into {} (map (comp :revision val) places))
            watches   (filter #(and (ok? %) (= :group-watch (:f %))) ops)
            finals    (into {}
                            (for [[k ops] by-group
                                  :when (not (transfer/late-key? k))
                                  :let [final  (filter #(and (:final? %) (= :group-watch (:f %))) ops)
                                        before (reduce min Long/MAX_VALUE (map :start final))
                                        change (last-change ops before)
                                        final  (group-by :node final)]
                                  node (:nodes test)]
                              [[node k] (final-state change (final node))]))
            errors    (apply merge-with concat
                             {:stale      (stale ops revision)
                              :mismatched (shared-revisions (vals places))
                              :compacted  (compaction-errors ops)
                              :bad-list   (list-errors (for [p (vals places)]
                                                         (assoc p :check (:lists p)))
                                                       (reached ops))
                              :unreached  (for [[at s] finals, :when (= :unreached s)] at)}
                             (for [[k ops] by-group
                                   :let [p (places k)]]
                               (merge (:errors p)
                                      (watch-errors (:at p) (filter #(and (ok? %) (= :group-watch (:f %))) ops)))))
            failures  (into (sorted-map)
                            (for [[kind es] errors, :when (seq es)]
                              [kind {:count (count es), :first (vec (take 5 es))}]))
            compacts  (count (filter #(and (ok? %) (= :compact (:f %))) ops))
            batches   (mapcat (comp :batches :out) watches)
            unknown   (vec (sort (for [[at s] finals, :when (= :unknown s)] at)))]
        {:valid?      (cond (seq failures) false
                            (or (seq unknown) (empty? batches) (zero? compacts)) :unknown
                            :else true)
         :writes      (count (filter #(and (ok? %) (= :group-write (:f %))) ops))
         :lists       (count (lists ops))
         :compactions compacts
         :watches     (count watches)
         ; Why watches ended before their time was up.
         :closed      (dissoc (frequencies (map (comp :closed :out) watches)) nil)
         :revisions   (count (distinct (map first batches)))
         :batches     (count batches)
         :events      (reduce + (map (comp count second) batches))
         :largest     (apply max 0 (for [w watches]
                                     (reduce + (map (comp count second) (:batches (:out w))))))
         :no-final-watch unknown
         :failures    failures}))))

;; Operations

(defn- some-group [offset] (+ offset (rand/long groups)))

(defn write-op
  "Writes 1 to 16 neighbouring members of a group in one transaction. One
  change in five is a deletion, but never the first, so every write has a
  revision."
  [offset values]
  (let [start (rand/long members)]
    {:type  :invoke, :f :group-write
     :value [(some-group offset)
             (vec (for [i (range (inc (rand/long 16)))]
                    [(mod (+ start i) members)
                     (when (or (zero? i) (pos? (rand/long 5))) (swap! values inc))]))]}))

(defn list-op [offset]
  {:type :invoke, :f :group-list, :value [(some-group offset) nil]})

(defn watch-op
  "Watches a group for up to two seconds, one time in four from an earlier
  revision than the voter's watches have reached: :rewind is how far along
  from the first one."
  [offset]
  {:type  :invoke, :f :group-watch
   :value [(some-group offset)
           (cond-> {:ms (+ 200 (rand/long 1800))}
             (zero? (rand/long 4)) (assoc :rewind (rand/double)))]})

(defn compact-op
  "Compacts this part of the history that is left."
  []
  {:type :invoke, :f :compact, :value (rand/double)})

(defn final-watches
  "What each thread does at the end: watches every group from its voter, on
  from where the voter's last watch ended. A watch far behind gets there in
  several steps."
  [offset]
  (for [_ (range 5), k (range offset (+ offset groups))]
    {:type :invoke, :f :group-watch, :final? true, :value [k {:ms 2000}]}))

(defn workload
  "The watch workload."
  [_opts]
  (let [values (atom 0)
        ops    (fn [offset]
                 (gen/any
                   (gen/mix (into [(fn [_ _] (list-op offset))
                                   (fn [_ _] (watch-op offset))]
                                  (repeat 8 (fn [_ _] (write-op offset values)))))
                   (gen/delay 15 (repeatedly compact-op))))]
    {:client          (WatchClient. (client/client) nil (atom {}) (atom 0) (atom 0))
     :checker         (watch-checker)
     :generator       (ops 0)
     :late-generator  (ops transfer/key-offset)
     :final-generator (gen/phases
                        (gen/sleep settle-secs)
                        (gen/each-thread (final-watches 0)))}))
