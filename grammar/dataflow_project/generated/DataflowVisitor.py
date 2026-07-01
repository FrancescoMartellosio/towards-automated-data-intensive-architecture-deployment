# Generated from Dataflow.g4 by ANTLR 4.13.1
from antlr4 import *
if "." in __name__:
    from .DataflowParser import DataflowParser
else:
    from DataflowParser import DataflowParser

# This class defines a complete generic visitor for a parse tree produced by DataflowParser.

class DataflowVisitor(ParseTreeVisitor):

    # Visit a parse tree produced by DataflowParser#dataflow.
    def visitDataflow(self, ctx:DataflowParser.DataflowContext):
        return self.visitChildren(ctx)


    # Visit a parse tree produced by DataflowParser#producer.
    def visitProducer(self, ctx:DataflowParser.ProducerContext):
        return self.visitChildren(ctx)


    # Visit a parse tree produced by DataflowParser#schema.
    def visitSchema(self, ctx:DataflowParser.SchemaContext):
        return self.visitChildren(ctx)


    # Visit a parse tree produced by DataflowParser#fieldDef.
    def visitFieldDef(self, ctx:DataflowParser.FieldDefContext):
        return self.visitChildren(ctx)


    # Visit a parse tree produced by DataflowParser#consumer.
    def visitConsumer(self, ctx:DataflowParser.ConsumerContext):
        return self.visitChildren(ctx)


    # Visit a parse tree produced by DataflowParser#type.
    def visitType(self, ctx:DataflowParser.TypeContext):
        return self.visitChildren(ctx)


    # Visit a parse tree produced by DataflowParser#frequency.
    def visitFrequency(self, ctx:DataflowParser.FrequencyContext):
        return self.visitChildren(ctx)


    # Visit a parse tree produced by DataflowParser#frequencyVal.
    def visitFrequencyVal(self, ctx:DataflowParser.FrequencyValContext):
        return self.visitChildren(ctx)


    # Visit a parse tree produced by DataflowParser#delivery.
    def visitDelivery(self, ctx:DataflowParser.DeliveryContext):
        return self.visitChildren(ctx)


    # Visit a parse tree produced by DataflowParser#deliveryVal.
    def visitDeliveryVal(self, ctx:DataflowParser.DeliveryValContext):
        return self.visitChildren(ctx)


    # Visit a parse tree produced by DataflowParser#actionComponent.
    def visitActionComponent(self, ctx:DataflowParser.ActionComponentContext):
        return self.visitChildren(ctx)


    # Visit a parse tree produced by DataflowParser#filterComponent.
    def visitFilterComponent(self, ctx:DataflowParser.FilterComponentContext):
        return self.visitChildren(ctx)


    # Visit a parse tree produced by DataflowParser#deriveComponent.
    def visitDeriveComponent(self, ctx:DataflowParser.DeriveComponentContext):
        return self.visitChildren(ctx)


    # Visit a parse tree produced by DataflowParser#deriveExpr.
    def visitDeriveExpr(self, ctx:DataflowParser.DeriveExprContext):
        return self.visitChildren(ctx)


    # Visit a parse tree produced by DataflowParser#selectComponent.
    def visitSelectComponent(self, ctx:DataflowParser.SelectComponentContext):
        return self.visitChildren(ctx)


    # Visit a parse tree produced by DataflowParser#selectExpr.
    def visitSelectExpr(self, ctx:DataflowParser.SelectExprContext):
        return self.visitChildren(ctx)


    # Visit a parse tree produced by DataflowParser#windowComponent.
    def visitWindowComponent(self, ctx:DataflowParser.WindowComponentContext):
        return self.visitChildren(ctx)


    # Visit a parse tree produced by DataflowParser#aggregateComponent.
    def visitAggregateComponent(self, ctx:DataflowParser.AggregateComponentContext):
        return self.visitChildren(ctx)


    # Visit a parse tree produced by DataflowParser#joinComponent.
    def visitJoinComponent(self, ctx:DataflowParser.JoinComponentContext):
        return self.visitChildren(ctx)


    # Visit a parse tree produced by DataflowParser#mapToStateComponent.
    def visitMapToStateComponent(self, ctx:DataflowParser.MapToStateComponentContext):
        return self.visitChildren(ctx)


    # Visit a parse tree produced by DataflowParser#mapToDataComponent.
    def visitMapToDataComponent(self, ctx:DataflowParser.MapToDataComponentContext):
        return self.visitChildren(ctx)


    # Visit a parse tree produced by DataflowParser#edge.
    def visitEdge(self, ctx:DataflowParser.EdgeContext):
        return self.visitChildren(ctx)


    # Visit a parse tree produced by DataflowParser#scheduleProp.
    def visitScheduleProp(self, ctx:DataflowParser.SchedulePropContext):
        return self.visitChildren(ctx)


    # Visit a parse tree produced by DataflowParser#aggExpr.
    def visitAggExpr(self, ctx:DataflowParser.AggExprContext):
        return self.visitChildren(ctx)


    # Visit a parse tree produced by DataflowParser#aggFunc.
    def visitAggFunc(self, ctx:DataflowParser.AggFuncContext):
        return self.visitChildren(ctx)


    # Visit a parse tree produced by DataflowParser#joinType.
    def visitJoinType(self, ctx:DataflowParser.JoinTypeContext):
        return self.visitChildren(ctx)


    # Visit a parse tree produced by DataflowParser#stateOperation.
    def visitStateOperation(self, ctx:DataflowParser.StateOperationContext):
        return self.visitChildren(ctx)


    # Visit a parse tree produced by DataflowParser#streamOperator.
    def visitStreamOperator(self, ctx:DataflowParser.StreamOperatorContext):
        return self.visitChildren(ctx)


    # Visit a parse tree produced by DataflowParser#compOp.
    def visitCompOp(self, ctx:DataflowParser.CompOpContext):
        return self.visitChildren(ctx)


    # Visit a parse tree produced by DataflowParser#arithOp.
    def visitArithOp(self, ctx:DataflowParser.ArithOpContext):
        return self.visitChildren(ctx)


    # Visit a parse tree produced by DataflowParser#typeName.
    def visitTypeName(self, ctx:DataflowParser.TypeNameContext):
        return self.visitChildren(ctx)


    # Visit a parse tree produced by DataflowParser#numLit.
    def visitNumLit(self, ctx:DataflowParser.NumLitContext):
        return self.visitChildren(ctx)


    # Visit a parse tree produced by DataflowParser#strLit.
    def visitStrLit(self, ctx:DataflowParser.StrLitContext):
        return self.visitChildren(ctx)


    # Visit a parse tree produced by DataflowParser#trueLit.
    def visitTrueLit(self, ctx:DataflowParser.TrueLitContext):
        return self.visitChildren(ctx)


    # Visit a parse tree produced by DataflowParser#falseLit.
    def visitFalseLit(self, ctx:DataflowParser.FalseLitContext):
        return self.visitChildren(ctx)


    # Visit a parse tree produced by DataflowParser#name.
    def visitName(self, ctx:DataflowParser.NameContext):
        return self.visitChildren(ctx)


    # Visit a parse tree produced by DataflowParser#isNotNullExpr.
    def visitIsNotNullExpr(self, ctx:DataflowParser.IsNotNullExprContext):
        return self.visitChildren(ctx)


    # Visit a parse tree produced by DataflowParser#funcExpr.
    def visitFuncExpr(self, ctx:DataflowParser.FuncExprContext):
        return self.visitChildren(ctx)


    # Visit a parse tree produced by DataflowParser#orExpr.
    def visitOrExpr(self, ctx:DataflowParser.OrExprContext):
        return self.visitChildren(ctx)


    # Visit a parse tree produced by DataflowParser#colRef.
    def visitColRef(self, ctx:DataflowParser.ColRefContext):
        return self.visitChildren(ctx)


    # Visit a parse tree produced by DataflowParser#parenExpr.
    def visitParenExpr(self, ctx:DataflowParser.ParenExprContext):
        return self.visitChildren(ctx)


    # Visit a parse tree produced by DataflowParser#arithExpr.
    def visitArithExpr(self, ctx:DataflowParser.ArithExprContext):
        return self.visitChildren(ctx)


    # Visit a parse tree produced by DataflowParser#searchedCaseExpr.
    def visitSearchedCaseExpr(self, ctx:DataflowParser.SearchedCaseExprContext):
        return self.visitChildren(ctx)


    # Visit a parse tree produced by DataflowParser#betweenExpr.
    def visitBetweenExpr(self, ctx:DataflowParser.BetweenExprContext):
        return self.visitChildren(ctx)


    # Visit a parse tree produced by DataflowParser#simpleCaseExpr.
    def visitSimpleCaseExpr(self, ctx:DataflowParser.SimpleCaseExprContext):
        return self.visitChildren(ctx)


    # Visit a parse tree produced by DataflowParser#notExpr.
    def visitNotExpr(self, ctx:DataflowParser.NotExprContext):
        return self.visitChildren(ctx)


    # Visit a parse tree produced by DataflowParser#isNullExpr.
    def visitIsNullExpr(self, ctx:DataflowParser.IsNullExprContext):
        return self.visitChildren(ctx)


    # Visit a parse tree produced by DataflowParser#compExpr.
    def visitCompExpr(self, ctx:DataflowParser.CompExprContext):
        return self.visitChildren(ctx)


    # Visit a parse tree produced by DataflowParser#litExpr.
    def visitLitExpr(self, ctx:DataflowParser.LitExprContext):
        return self.visitChildren(ctx)


    # Visit a parse tree produced by DataflowParser#andExpr.
    def visitAndExpr(self, ctx:DataflowParser.AndExprContext):
        return self.visitChildren(ctx)


    # Visit a parse tree produced by DataflowParser#builtinFunc.
    def visitBuiltinFunc(self, ctx:DataflowParser.BuiltinFuncContext):
        return self.visitChildren(ctx)



del DataflowParser