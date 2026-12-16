#!/usr/bin/env bash
# CI's container images, pulled from the first source that serves them.
#
#   scripts/ci_images.sh compose <compose args...> -- <services...>
#       pull the services' images, then `docker compose <args> up -d --wait <services>`
#   scripts/ci_images.sh image <name:tag>
#       pull one image and print its full reference (for `docker run`)
#
# The sources are tried in order: CDC_IMAGE_PREFIX (the workflows set ECR Public's mirror of Docker
# Hub's official images), then CDC_IMAGE_FALLBACKS (default: Google's Docker Hub mirror, then Docker
# Hub itself). They serve the same images, by digest for every pinned one. Each source gets
# CDC_IMAGE_TRIES pulls (default 3), CDC_IMAGE_PAUSE seconds apart and growing (default 10). Docker
# Hub throttles GitHub's runner IPs, and ECR Public limits anonymous pulls per second and data per
# month, so a job falls through to the next source rather than failing. compose's `up` uses the
# source whose pull worked, so it never pulls again from one that just failed.
set -uo pipefail

sources=("${CDC_IMAGE_PREFIX-public.ecr.aws/docker/library/}")
read -ra fallbacks <<<"${CDC_IMAGE_FALLBACKS-mirror.gcr.io/library/ docker.io/library/}"
sources+=("${fallbacks[@]}")
tries=${CDC_IMAGE_TRIES:-3}
pause=${CDC_IMAGE_PAUSE:-10}

attempt() {
    local i
    for ((i = 1; i <= tries; i++)); do
        "$@" && return 0
        ((i < tries)) && sleep $((i * pause))
    done
    return 1
}

usage() {
    echo "usage: $0 compose <compose args...> -- <services...> | image <name:tag>" >&2
    exit 2
}

mode=${1:-}
shift || usage
case $mode in
compose)
    args=()
    while (($#)) && [[ $1 != -- ]]; do
        args+=("$1")
        shift
    done
    (($#)) || usage
    shift
    (($#)) || usage
    for prefix in "${sources[@]}"; do
        if CDC_IMAGE_PREFIX=$prefix attempt docker compose "${args[@]}" pull "$@"; then
            echo "ci_images: images from ${prefix:-Docker Hub}" >&2
            if [[ -n ${GITHUB_ENV:-} ]]; then
                echo "CDC_IMAGE_PREFIX=$prefix" >>"$GITHUB_ENV" # later steps name the same images
            fi
            CDC_IMAGE_PREFIX=$prefix exec docker compose "${args[@]}" up -d --wait "$@"
        fi
        echo "ci_images: pulls from ${prefix:-Docker Hub} failed; trying the next source" >&2
    done
    ;;
image)
    (($# == 1)) || usage
    for prefix in "${sources[@]}"; do
        if attempt docker pull "${prefix}$1" >&2; then
            echo "ci_images: images from ${prefix:-Docker Hub}" >&2
            echo "${prefix}$1"
            exit 0
        fi
        echo "ci_images: pulls from ${prefix:-Docker Hub} failed; trying the next source" >&2
    done
    ;;
*) usage ;;
esac
echo "ci_images: every source failed: ${sources[*]}" >&2
exit 1
