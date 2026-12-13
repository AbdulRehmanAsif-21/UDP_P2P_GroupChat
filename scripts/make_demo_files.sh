#!/usr/bin/env bash
# Creates the random test files used in the live demo.
set -e

mkdir -p demo_files

head -c 3000000 /dev/urandom > demo_files/demo1.bin
head -c 2500000 /dev/urandom > demo_files/demo2.bin
head -c 8000000 /dev/urandom > demo_files/demo_big.bin

sha256sum demo_files/*.bin
