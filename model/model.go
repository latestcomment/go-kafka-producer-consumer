package model

type Transaction struct {
	TransactionId     string  `json:"trx_id"`
	Channel           string  `json:"channel"`
	TransactionAmount float64 `json:"trx_amount"`
	UserId            string  `json:"user_id"`
}
