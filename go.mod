module github.com/crossloom/spectre

go 1.27.4

require (
	github.com/crossloom/maquiladora v0.2026.1227
	github.com/ebitengine/purego v0.11.3
	golang.org/x/sys v0.51.0
)

require github.com/magefile/mage v1.17.2 // indirect

tool github.com/magefile/mage

retract v0.2026.1229 // can make a second connection
