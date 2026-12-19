package platform

import (
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// Fields preserves zero values in both filters and partial updates.
type Fields = map[string]any

func Lock(tx *gorm.DB) *gorm.DB {
	return tx.Clauses(clause.Locking{Strength: clause.LockingStrengthUpdate})
}

func SkipLocked(tx *gorm.DB) *gorm.DB {
	return tx.Clauses(clause.Locking{Strength: clause.LockingStrengthUpdate, Options: clause.LockingOptionsSkipLocked})
}

func InsertOnce(tx *gorm.DB, model any) error {
	return tx.Clauses(clause.OnConflict{DoNothing: true}).Create(model).Error
}

func Eq(column, value any) clause.Expression  { return clause.Eq{Column: column, Value: value} }
func Ne(column, value any) clause.Expression  { return clause.Neq{Column: column, Value: value} }
func Gt(column, value any) clause.Expression  { return clause.Gt{Column: column, Value: value} }
func Gte(column, value any) clause.Expression { return clause.Gte{Column: column, Value: value} }
func Lt(column, value any) clause.Expression  { return clause.Lt{Column: column, Value: value} }
func Lte(column, value any) clause.Expression { return clause.Lte{Column: column, Value: value} }

func Asc(column string) clause.OrderByColumn {
	return clause.OrderByColumn{Column: clause.Column{Name: column}}
}
func Desc(column string) clause.OrderByColumn {
	return clause.OrderByColumn{Column: clause.Column{Name: column}, Desc: true}
}

func Before(column string, at int64, key, id string) clause.Expression {
	return clause.Or(Lt(column, at), clause.And(Eq(column, at), Lt(key, id)))
}
func After(column string, at int64, key, id string) clause.Expression {
	return clause.Or(Gt(column, at), clause.And(Eq(column, at), Gt(key, id)))
}

func Col(table, column string) clause.Column {
	return clause.Column{Table: table, Name: column}
}

func Join(kind clause.JoinType, model interface{ TableName() string }, on ...clause.Expression) clause.Join {
	return clause.Join{Type: kind, Table: clause.Table{Name: model.TableName()}, ON: clause.Where{Exprs: on}}
}

// Project lets GORM render aggregates and aliased fields with the active dialect.
func Project(columns ...clause.Expression) clause.Select {
	return clause.Select{Expression: clause.CommaExpression{Exprs: columns}}
}
