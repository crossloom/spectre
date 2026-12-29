## what

brief summary of the change.

## why

problem solved or design reason.

## verification

- `go vet ./...`
- `go tool mage test`
- the same tests with `-race`, if streams or callbacks are involved
- a test that fails without the change
