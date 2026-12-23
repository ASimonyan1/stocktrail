// Package model defines the values shared by the API and storage layer.
// Money is expressed in kopecks, never floating point.
package model

import "errors"

var (
	ErrConflict = errors.New("key already used for a different order")
	ErrStock    = errors.New("not enough stock")
	ErrNotFound = errors.New("unknown order or product")
)

type Item struct {
	SKU string `json:"sku"`
	Qty int    `json:"qty"`
}

type Order struct {
	ID    int64  `json:"id"`
	Items []Item `json:"items"`
	Total int64  `json:"total"`
}

type Product struct {
	SKU       string `json:"sku"`
	Available int    `json:"available"`
	Price     int64  `json:"price"`
}
