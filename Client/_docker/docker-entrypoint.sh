#!/bin/sh
# Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
#
# This file is part of the gaeco platform system.
#
# Use of this file is governed by the terms of the license
# in LICENSE.md at the root of this repository.
# Unauthorized copying, modification, distribution, or use of this file,
# via any medium, is strictly prohibited except as expressly permitted
# under that license.

# Replace environment variables in all JavaScript files
# This allows runtime configuration of the built application

echo "Validating required environment variables..."

# Extract the required variables from ENV_SCHEMA in env.d.ts - the same single source the build
# reads (vite.config.ts), so a variable added there cannot be forgotten here.
#
# The block is located first and checked on its own. Going straight for the variable names and
# swallowing a failure with `|| true` meant that a renamed schema, a moved file or any change to its
# formatting produced an empty list, and the container then reported "All required environment
# variables are set" without having checked a single one. An ENV_SCHEMA that is legitimately empty
# is still fine - a block that cannot be found at all is not.
SCHEMA_BLOCK=$(sed -n '/^export const ENV_SCHEMA = {/,/^} as const;/p' /app/env.d.ts)

if [ -z "$SCHEMA_BLOCK" ]; then
    echo "ERROR: Could not read the ENV_SCHEMA block from /app/env.d.ts."
    echo "Refusing to start rather than skipping configuration validation."
    exit 1
fi

# Digits are part of the character class: a name like VITE_API_V2_URL would otherwise be read as
# VITE_API_V and reported missing under a name nobody configured.
REQUIRED_VARS=$(printf '%s' "$SCHEMA_BLOCK" | grep -oE 'VITE_[A-Z0-9_]+' || true)

# Check if all required variables are set
MISSING_VARS=""
for var in $REQUIRED_VARS; do
    eval "value=\${$var}"
    if [ -z "$value" ]; then
        MISSING_VARS="$MISSING_VARS $var"
    fi
done

if [ -n "$MISSING_VARS" ]; then
    echo "ERROR: Required environment variables are not set:$MISSING_VARS"
    echo "Please set these variables in your docker-compose.yml or environment."
    exit 1
fi

echo "All required environment variables are set."
echo "Injecting runtime environment variables..."

# Collect one sed expression covering every VITE_ variable, so the JS files are rewritten once
# rather than once per variable. The loop must not run in a pipeline subshell, or SED_EXPR would
# be lost when it ends - hence the redirect from a temporary file rather than `env | while`.
env | grep '^VITE_' > /tmp/vite_env

SED_EXPR=""
while IFS='=' read -r name value; do
    placeholder="${name}_PLACEHOLDER"

    echo "Replacing ${placeholder} with value from ${name}"

    # Two rounds of escaping, because the value has to survive two different readers.
    #
    # First the JavaScript one. The placeholder does not sit in the file on its own - the bundler
    # puts it inside a string literal, and in the current build that literal is a template string:
    #   fetch(`VITE_API_URL_PLACEHOLDER${path}`)
    # A value carrying a quote, a backtick or a backslash would therefore end or corrupt the literal,
    # and a "${...}" in it would be executed as an interpolation rather than kept. Every literal
    # form is escaped for, since which one the bundler emits is not ours to choose; the backslash
    # goes first so the backslashes added afterwards are not escaped twice. \' \" \` and \$ all mean
    # the bare character in each of the three forms, so this is safe in all of them.
    js_value=$(printf '%s' "$value" | sed \
        -e 's/\\/\\\\/g' \
        -e 's/"/\\"/g' \
        -e "s/'/\\\\'/g" \
        -e 's/`/\\`/g' \
        -e 's/\$/\\$/g')

    # Then sed's own: in the replacement half of the s|...|...| below, the backslash (including the
    # ones just added), the & (which stands for the whole match) and the | delimiter are special.
    # The / must NOT be listed here even though the value usually contains one: this escaping
    # command is itself /-delimited, and busybox sed then reads the / inside the bracket as the
    # end of the pattern - which silently turned every / of a URL into an &, i.e. into a second
    # copy of the placeholder.
    escaped_value=$(printf '%s' "$js_value" | sed 's/[\\&|]/\\&/g')

    SED_EXPR="${SED_EXPR}s|${placeholder}|${escaped_value}|g;"
done < /tmp/vite_env

rm -f /tmp/vite_env

if [ -n "$SED_EXPR" ]; then
    # find fails when sed fails on a file; the placeholders would stay and the app would not work.
    if ! find /usr/share/nginx/html -type f -name "*.js" -exec sed -i "$SED_EXPR" {} +; then
        echo "ERROR: Could not inject the environment variables into the JavaScript files."
        exit 1
    fi
fi

echo "Environment variables injected successfully"

# Execute the CMD
exec "$@"
