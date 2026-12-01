module github.com/defjs/defgo/adapter/resty

go 1.27

require (
	github.com/defjs/defgo v0.0.0
	resty.dev/v3 v3.0.0-rc.4
)

require golang.org/x/net v0.43.0 // indirect

replace github.com/defjs/defgo => ../..
