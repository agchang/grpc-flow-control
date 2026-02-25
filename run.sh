#!/usr/bin/env bash
# Wrapper to ensure Gradle runs with Java 17
export JAVA_HOME=/Users/agc/Library/Java/JavaVirtualMachines/ms-17.0.16/Contents/Home
exec ./gradlew "$@"
