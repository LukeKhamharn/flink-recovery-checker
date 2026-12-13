Harness setup error: the Hadoop client-lib copy ran as the image's non-root user and could not write the new volume (Permission denied). Flink never started. Fixed with --user root.

trial-hdfs-stock-2: harness timing defect. Each `hdfs dfs` call starts a JVM in the emulated amd64
container, which takes seconds, and the HDFS listing made several of them. The standby JobManager
recovered and subsumed checkpoint 3 before the harness read its metadata. Fixed: listings now use one
WebHDFS LISTSTATUS request (size + mtime). No Flink verdict.
