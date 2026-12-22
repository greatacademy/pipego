//go:build !(darwin && arm64) || smartturn_external

package smartturn

var embeddedLibBytes []byte

const embeddedLibFileName = "libpipego_smartturn.so"
