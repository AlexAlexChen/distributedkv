#!/bin/sh
# Minimal Gradle wrapper launcher. The standard generated script is longer;
# this one only needs java on PATH (or JAVA_HOME set) and
# gradle/wrapper/gradle-wrapper.jar next to it.
# NOTE: gradle-wrapper.jar is a binary and is not in the GitHub repo
# (it could not be pushed through the text-only connector used for the
# repair commit). Generate it once with a system Gradle:
#     gradle wrapper --gradle-version 8.5
# or download Gradle 8.5 from https://gradle.org/releases/ and use
# `gradle` directly instead of ./gradlew.
set -e
APP_HOME=$(cd "$(dirname "$0")" && pwd)
if [ -n "$JAVA_HOME" ] && [ -x "$JAVA_HOME/bin/java" ]; then
    JAVA="$JAVA_HOME/bin/java"
else
    JAVA=java
fi
if [ ! -f "$APP_HOME/gradle/wrapper/gradle-wrapper.jar" ]; then
    echo "gradle/wrapper/gradle-wrapper.jar is missing." >&2
    echo "Generate it once with: gradle wrapper --gradle-version 8.5" >&2
    echo "(requires a system Gradle; see README)" >&2
    exit 1
fi
exec "$JAVA" -classpath "$APP_HOME/gradle/wrapper/gradle-wrapper.jar" \
    org.gradle.wrapper.GradleWrapperMain "$@"
