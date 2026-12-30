(ns konserve-lmdb.lock-file
  "Reserve physical backing for LMDB's writable mutex and reader table before mmap."
  (:import [java.io File]
           [java.lang.foreign Arena FunctionDescriptor Linker Linker$Option MemoryLayout ValueLayout]
           [java.lang.invoke MethodHandle]))

(set! *warn-on-reflection* true)

;; Linux fallocate(KEEP_SIZE) allocates sparse pages without writing a byte
;; or changing the size LMDB uses to calculate its reader count. Do not use
;; posix_fallocate: the libc fallback can write over concurrent updates.
(def ^:private calls
  (delay
    (let [linker (Linker/nativeLinker)
          call (fn [name args & opts]
                 (.downcallHandle linker
                                  (.orElseThrow (.find (.defaultLookup linker) ^String name))
                                  (FunctionDescriptor/of ValueLayout/JAVA_INT (into-array MemoryLayout args))
                                  (into-array Linker$Option opts)))
          i ValueLayout/JAVA_INT
          l ValueLayout/JAVA_LONG
          errno (Linker$Option/captureCallState (into-array String ["errno"]))]
      {:open (call "open" [ValueLayout/ADDRESS i i] errno (Linker$Option/firstVariadicArg 2))
       :allocate (call "fallocate" [i i l l] errno)
       :close (call "close" [i])})))

(defn- linux-reserve! [^File file ^long length]
  (let [{:keys [^MethodHandle open ^MethodHandle allocate ^MethodHandle close]} @calls]
    (with-open [arena (Arena/ofConfined)]
      (let [state (.allocate arena (Linker$Option/captureStateLayout))
            ;; O_RDWR | O_CREAT | O_CLOEXEC. Match mdb_env_open's permissions.
            fd (.invokeWithArguments open (object-array [state (.allocateFrom arena (.getPath file))
                                                         (int 02000102) (int 0644)]))]
        (if (neg? fd)
          (.get state ValueLayout/JAVA_INT 0)
          (try
            (when (neg? (.invokeWithArguments allocate (object-array [state fd (int 1) 0 length])))
              (.get state ValueLayout/JAVA_INT 0))
            (finally (.invokeWithArguments close (object-array [fd])))))))))

(defn reserve! [^File file read-only?]
  ;; LMDB 0.9 defaults to 126 reader slots plus two cache-line-aligned
  ;; headers. Cover 64- and 128-byte layouts and any larger existing table.
  (let [length (max 16384 (.length file))
        linux? (= "Linux" (System/getProperty "os.name"))
        errno (when linux? (linux-reserve! file length))]
    (cond
      ;; LMDB itself omits the lock on EROFS for read-only environments.
      (and read-only? (= 30 errno)) nil
      (and linux? (nil? errno)) nil
      ;; On filesystems without reservation support retain a conservative
      ;; headroom check. This cannot protect against concurrent exhaustion.
      (or (not linux?) (= 95 errno))
      (when (and (not (and read-only? (not (.canWrite (.getParentFile file)))))
                 (< (.getUsableSpace (.getParentFile file)) length))
        (throw (ex-info "Insufficient space for LMDB lock table"
                        {:type :konserve-lmdb/lock-capacity :path (.getPath file)})))
      :else
      (throw (ex-info (str "Cannot reserve LMDB lock table (errno " errno ")")
                      {:type (if (#{28 122} errno) :konserve-lmdb/lock-capacity :konserve-lmdb/lock-open)
                       :rc errno :path (.getPath file)})))))
