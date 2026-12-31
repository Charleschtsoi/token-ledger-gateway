package lua

import _ "embed"

//go:embed tpm_admit.lua
var TPMAdmit string

//go:embed tpm_reconcile.lua
var TPMReconcile string

//go:embed fefo_reserve.lua
var FEFOReserve string

//go:embed fefo_settle.lua
var FEFOSettle string
