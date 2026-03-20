package models

type Submission struct {
	ID        int    `json:"id"`
	UserID    int    `json:"user_id"`
	ProblemID int    `json:"problem_id"`
	Language  string `json:"language"`
	Code      string `json:"code"`
	Status    string `json:"status"`
}
