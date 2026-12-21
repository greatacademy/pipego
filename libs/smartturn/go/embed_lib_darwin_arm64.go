//go:build darwin && arm64 && !smartturn_external

package smartturn

import _ "embed"

//go:embed assets/libpipego_smartturn_darwin_arm64.dylib
var embeddedLibBytes []byte

const embeddedLibFileName = "libpipego_smartturn.dylib"
