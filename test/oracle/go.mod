module oraclecheck

go 1.23

require (
	cborstream v0.0.0
	github.com/fxamacker/cbor/v2 v2.9.1
)

require github.com/x448/float16 v0.8.4 // indirect

replace cborstream => ../..
