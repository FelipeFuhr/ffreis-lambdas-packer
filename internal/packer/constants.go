package packer

const (
	artifactZipExt         = ".zip"
	artifactBootstrap      = "bootstrap"
	artifactBootstrapZip   = "bootstrap.zip"
	contentTypeZip         = "application/zip"
	errDeleteErrorsPrefix  = "delete errors"
	defaultDeleteBatchSize = 1000

	// tempZipPattern is the os.CreateTemp pattern for the staged zip built from a
	// raw artifact. The empty dir argument makes it land in the OS temp dir, which
	// honours TMPDIR.
	tempZipPattern = "lambdas-packer-*.zip"
)
