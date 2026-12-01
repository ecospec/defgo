package openapiexport_test

import (
	"fmt"
	"time"
	"uuid"

	"github.com/defjs/defgo"
	"github.com/defjs/defgo/bind"
	"github.com/defjs/defgo/openapiexport"
	"github.com/defjs/defgo/sse"
)

func ExampleNewDocument() {
	type Item struct {
		ID      uuid.UUID `json:"id"`
		Created time.Time `json:"created"`
	}
	type Key struct {
		ID uuid.UUID `path:"id"`
	}
	type Update struct {
		ID   uuid.UUID           `path:"id"`
		Name defgo.Patch[string] `json:"name,omitzero"`
	}
	type Subscribe struct {
		Topic string `body:"raw"`
	}
	doc := openapiexport.NewDocument("Items", "1.0.0")
	get := bind.GET[Key, Item, defgo.NoBody]("getItem", "/items/:id")
	patch := bind.PATCH[Update, defgo.NoBody, defgo.NoBody]("updateItem", "/items/:id")
	events := sse.NewEventMux[string]().OnText("message", func(text string) string { return text })
	subscribe := bind.SSEPost[Subscribe, string, defgo.NoBody]("subscribe", "/events", events)
	socket := bind.WS[Key, string, Item]("watchItem", "/items/:id")
	// Registration only inspects types; it never opens a connection.
	for _, err := range []error{
		openapiexport.AddRequest(doc, get),
		openapiexport.AddRequest(doc, patch),
		openapiexport.AddSSE(doc, subscribe),
		openapiexport.AddWS(doc, socket),
	} {
		if err != nil {
			panic(err)
		}
	}
	data, err := doc.JSON()
	if err != nil {
		panic(err)
	}
	fmt.Println(string(data))
	// Output:
	// {
	//   "openapi": "3.1.0",
	//   "info": {
	//     "title": "Items",
	//     "version": "1.0.0"
	//   },
	//   "paths": {
	//     "/items/{id}": {
	//       "get": {
	//         "operationId": "getItem",
	//         "parameters": [
	//           {
	//             "in": "path",
	//             "name": "id",
	//             "required": true,
	//             "schema": {
	//               "format": "uuid",
	//               "type": "string"
	//             }
	//           }
	//         ],
	//         "responses": {
	//           "200": {
	//             "content": {
	//               "application/json": {
	//                 "schema": {
	//                   "$ref": "#/components/schemas/Item"
	//                 }
	//               }
	//             },
	//             "description": "OK"
	//           }
	//         }
	//       },
	//       "patch": {
	//         "operationId": "updateItem",
	//         "parameters": [
	//           {
	//             "in": "path",
	//             "name": "id",
	//             "required": true,
	//             "schema": {
	//               "format": "uuid",
	//               "type": "string"
	//             }
	//           }
	//         ],
	//         "requestBody": {
	//           "content": {
	//             "application/json": {
	//               "schema": {
	//                 "$ref": "#/components/schemas/UpdateItemBody"
	//               }
	//             }
	//           },
	//           "required": true
	//         },
	//         "responses": {
	//           "204": {
	//             "description": "No Content"
	//           }
	//         }
	//       },
	//       "x-defgo-ws": {
	//         "incoming": {
	//           "type": "string"
	//         },
	//         "operationId": "watchItem",
	//         "outgoing": {
	//           "$ref": "#/components/schemas/Item"
	//         },
	//         "parameters": [
	//           {
	//             "in": "path",
	//             "name": "id",
	//             "required": true,
	//             "schema": {
	//               "format": "uuid",
	//               "type": "string"
	//             }
	//           }
	//         ]
	//       }
	//     },
	//     "/events": {
	//       "post": {
	//         "operationId": "subscribe",
	//         "requestBody": {
	//           "content": {
	//             "text/plain": {
	//               "schema": {
	//                 "type": "string"
	//               }
	//             }
	//           },
	//           "required": true
	//         },
	//         "responses": {
	//           "200": {
	//             "content": {
	//               "text/event-stream": {
	//                 "schema": {
	//                   "type": "string"
	//                 }
	//               }
	//             },
	//             "description": "OK"
	//           }
	//         }
	//       }
	//     }
	//   },
	//   "components": {
	//     "schemas": {
	//       "Item": {
	//         "properties": {
	//           "created": {
	//             "format": "date-time",
	//             "type": "string"
	//           },
	//           "id": {
	//             "format": "uuid",
	//             "type": "string"
	//           }
	//         },
	//         "required": [
	//           "id",
	//           "created"
	//         ],
	//         "type": "object"
	//       },
	//       "UpdateItemBody": {
	//         "properties": {
	//           "name": {
	//             "type": [
	//               "string",
	//               "null"
	//             ]
	//           }
	//         },
	//         "type": "object"
	//       }
	//     }
	//   }
	// }
}
