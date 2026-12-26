package packer

const (
	testUnexpectedErrorFmt  = "unexpected error: %v"
	testExpectedErrorGotNil = "expected error, got nil"

	testBucket = "bucket"
	testRegion = "us-east-1"

	testPrefixDev = "lambdas/dev/"

	testPrefixP = "p/"

	testKeyFnZip   = "p/fn.zip"
	testKeyFn1Zip  = "p/fn1.zip"
	testKeyFn2Zip  = "p/fn2.zip"
	testKeyFn3Zip  = "p/fn3.zip"
	testKeyBadZip  = "p/bad.zip"
	testKeyExtraJS = "p/extra.js"
)
