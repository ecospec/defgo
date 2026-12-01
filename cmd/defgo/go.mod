module github.com/defjs/defgo/cmd/defgo

go 1.27

require (
	github.com/defjs/defgo v0.0.0
	github.com/pb33f/go-yaml v0.2.0
	github.com/pb33f/libopenapi v0.45.1
)

replace github.com/defjs/defgo => ../..

require (
	github.com/bahlo/generic-list-go v0.2.0 // indirect
	github.com/buger/jsonparser v1.1.2 // indirect
	github.com/pb33f/jsonpath v0.8.5 // indirect
	github.com/pb33f/ordered-map/v2 v2.3.2 // indirect
	golang.org/x/sync v0.25.0 // indirect
)
