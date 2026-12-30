#!/bin/sh
# Print the license and notice files of every third-party package compiled into
# the sidecar, and of the CA bundle in its image. Run from the engine module with the settings of the release build.
set -eu
files=$(mktemp)
packages=$(mktemp)
echo "Go standard library|$(go env GOROOT)/LICENSE" > "$files"
# The image copies the CA bundle from this Debian package.
echo "Mozilla CA certificates, packaged by Debian|/usr/share/doc/ca-certificates/copyright" >> "$files"
# The contract is replaced by local source and belongs to this project.
go list -deps -f '{{with .Module}}{{if not (or .Main .Replace)}}{{.Path}} {{.Version}} {{.Dir}} {{$.Dir}}{{end}}{{end}}' . > "$packages"
sort -u "$packages" | while read -r module version root dir; do
    # Some packages carry their own license below the module root.
    while :; do
        find "$dir" -maxdepth 1 -type f \( -iname 'LICENSE*' -o -iname 'LICENCE*' -o -iname 'COPYING*' -o -iname 'NOTICE*' -o -iname 'PATENTS*' \) \
            ! -name '*.go' | sed "s|^|$module $version\||"
        [ "$dir" != "$root" ] || break
        dir=$(dirname "$dir")
    done
    [ -n "$(find "$root" -maxdepth 1 -type f \( -iname 'LICENSE*' -o -iname 'LICENCE*' -o -iname 'COPYING*' \))" ] || {
        echo "No license file in $module $version" >&2
        exit 1
    }
done >> "$files"
echo "The sidecar contains the following third-party software."
sort -u "$files" | while IFS='|' read -r name file; do
    path=${file#*@*/}
    [ "$path" != "$file" ] || path=$(basename "$file")
    printf '\n%s\n%s, %s\n%s\n\n' "$(printf '%080d' 0 | tr 0 =)" "$name" "$path" "$(printf '%080d' 0 | tr 0 =)"
    cat "$file"
done
