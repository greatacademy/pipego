//go:build !smartturn_external

package smartturn

import _ "embed"

//go:embed assets/smart-turn-v3.2-cpu.onnx
var embeddedModelBytes []byte
