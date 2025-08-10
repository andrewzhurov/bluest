((nil . ((eglot-workspace-configuration . (:rust-analyzer (:cargo (:targetDir "target-clippy"
                                                                   :allTargets t
                                                                   ;; :target "aarch64-linux-android"
                                                                   :features ["java-spaghetti/rust-analyzer"])
                                                           :server (:extraEnv (:CARGO_TARGET_DIR "target-clippy"))
                                                           :diagnostics (:disabled ["non_camel_case_types"]))
                                                          ))
         ;; (rust-rustfmt-switches . ("--edition" "2024")) ;; doesn't work, rust-mode seem to take global value
         )))
