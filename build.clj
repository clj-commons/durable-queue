(ns build
  "durable-queue's build script. Entirely driven by `bb`."
  (:require [babashka.deps-deploy :as dd]
            [babashka.tasks :refer [shell]]
            [clojure.tools.build.api :as b]
            [clojure.tools.deps.edn :as deps]))

(def lib 'org.clj-commons/durable-queue)
(def version (-> (deps/project-deps) :aliases :neil :project :version))
(def snapshot
  (let [[_ m-m rel] (re-find #"(.*)\.(\d+)$" version)]
    (str m-m "." (inc (parse-long rel)) "-SNAPSHOT")))
(def class-dir "target/classes")

(defn- pom-template [version]
  [[:description "An in-process task-queue that is backed by disk."]
   [:url "https://github.com/clj-commons/durable-queue"]
   [:licenses
    [:license
     [:name "Eclipse Public License"]
     [:url "http://www.eclipse.org/legal/epl-v10.html"]]]
   [:developers
    [:developer
     [:name "Zach Tellman"]]]
   [:scm
    [:url "https://github.com/clj-commons/durable-queue"]
    [:connection "scm:git:https://github.com/clj-commons/durable-queue.git"]
    [:developerConnection "scm:git:ssh:git@github.com:clj-commons/durable-queue.git"]
    [:tag (str "v" version)]]])

(defn- jar-opts [opts]
  (let [version (if (:snapshot opts) snapshot version)]
    (assoc opts
           :lib lib   :version version
           :jar-file  (format "target/%s-%s.jar" lib version)
           :basis     (b/create-basis {})
           :class-dir class-dir
           :target    "target"
           :src-dirs  ["src"]
           :pom-data  (pom-template version))))

(defn jar "Build the JAR file."
  {:org.babashka/cli {:spec {:snapshot {:coerce :boolean}}}}
  [opts]
  (let [opts (jar-opts opts)]
    (b/delete {:path "target"})
    (println "\nWriting pom.xml...")
    (b/write-pom opts)
    (println "\nCopying source...")
    (b/copy-dir {:src-dirs ["resources" "src"] :target-dir class-dir})
    (println "\nBuilding" (:jar-file opts) "...")
    (b/jar opts))
  opts)

(defn deploy "Deploy the JAR to Clojars."
  {:org.babashka/cli {:spec {:snapshot {:coerce :boolean}}}}
  [opts]
  (let [{:keys [jar-file] :as opts} (jar-opts opts)]
    (dd/deploy {:installer :remote :artifact (b/resolve-path jar-file)
                :pom-file (b/pom-path (select-keys opts [:lib :class-dir]))}))
  opts)

;; test-related tasks:

(defn run-tests "Run the test suite for various Clojure/JDK versions, and options."
  {:org.babashka/cli {:spec {:all-versions {:coerce :boolean}
                             :bench        {:coerce :boolean}
                             :clj          {} ; string
                             :jdk          {} ; string
                             :stress       {:coerce :boolean}}}}
  [opts]
  (let [versions (if (:all-versions opts)
                   ["1.10" "1.11" "1.12" "1.13"]
                   [(str "1." (:clj opts "10"))])
        test-selectors
        (cond (:bench opts)  ["-i" ":benchmark"]
              (:stress opts) ["-i" ":stress"]
              :else          ["-e" ":benchmark"
                              "-e" ":stress"])]
    (doseq [v versions]
      (println "\nTesting Clojure" v)
      (apply shell "clojure"
             (str "-M"
                  ":" v
                  ":test:runner"
                  ;; we treat 25+ as 25
                  ":jdk" (:jdk opts "25"))
             test-selectors))))
