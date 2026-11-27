#!/bin/bash
# Prints the CPU, the cores, the memory and the OS, for the run log.
if [ "$(uname)" = Darwin ]; then
  echo "$(sysctl -n machdep.cpu.brand_string), $(sysctl -n hw.ncpu) cores, $(( $(sysctl -n hw.memsize) / 1073741824 )) GB, macOS $(sw_vers -productVersion)"
else
  echo "$(uname -m), $(nproc) cores, $(( $(getconf _PHYS_PAGES) * $(getconf PAGESIZE) / 1073741824 )) GB, $(uname -sr)"
fi
