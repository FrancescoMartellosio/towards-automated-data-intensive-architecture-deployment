# Generated from Dataflow.g4 by ANTLR 4.13.1
from antlr4 import *
if "." in __name__:
    from .DataflowParser import DataflowParser
else:
    from DataflowParser import DataflowParser

# This class defines a complete listener for a parse tree produced by DataflowParser.
class DataflowListener(ParseTreeListener):

    # Enter a parse tree produced by DataflowParser#dataflow.
    def enterDataflow(self, ctx:DataflowParser.DataflowContext):
        pass

    # Exit a parse tree produced by DataflowParser#dataflow.
    def exitDataflow(self, ctx:DataflowParser.DataflowContext):
        pass


    # Enter a parse tree produced by DataflowParser#producer.
    def enterProducer(self, ctx:DataflowParser.ProducerContext):
        pass

    # Exit a parse tree produced by DataflowParser#producer.
    def exitProducer(self, ctx:DataflowParser.ProducerContext):
        pass


    # Enter a parse tree produced by DataflowParser#schema.
    def enterSchema(self, ctx:DataflowParser.SchemaContext):
        pass

    # Exit a parse tree produced by DataflowParser#schema.
    def exitSchema(self, ctx:DataflowParser.SchemaContext):
        pass


    # Enter a parse tree produced by DataflowParser#fieldDef.
    def enterFieldDef(self, ctx:DataflowParser.FieldDefContext):
        pass

    # Exit a parse tree produced by DataflowParser#fieldDef.
    def exitFieldDef(self, ctx:DataflowParser.FieldDefContext):
        pass


    # Enter a parse tree produced by DataflowParser#consumer.
    def enterConsumer(self, ctx:DataflowParser.ConsumerContext):
        pass

    # Exit a parse tree produced by DataflowParser#consumer.
    def exitConsumer(self, ctx:DataflowParser.ConsumerContext):
        pass


    # Enter a parse tree produced by DataflowParser#type.
    def enterType(self, ctx:DataflowParser.TypeContext):
        pass

    # Exit a parse tree produced by DataflowParser#type.
    def exitType(self, ctx:DataflowParser.TypeContext):
        pass


    # Enter a parse tree produced by DataflowParser#frequency.
    def enterFrequency(self, ctx:DataflowParser.FrequencyContext):
        pass

    # Exit a parse tree produced by DataflowParser#frequency.
    def exitFrequency(self, ctx:DataflowParser.FrequencyContext):
        pass


    # Enter a parse tree produced by DataflowParser#frequencyVal.
    def enterFrequencyVal(self, ctx:DataflowParser.FrequencyValContext):
        pass

    # Exit a parse tree produced by DataflowParser#frequencyVal.
    def exitFrequencyVal(self, ctx:DataflowParser.FrequencyValContext):
        pass


    # Enter a parse tree produced by DataflowParser#delivery.
    def enterDelivery(self, ctx:DataflowParser.DeliveryContext):
        pass

    # Exit a parse tree produced by DataflowParser#delivery.
    def exitDelivery(self, ctx:DataflowParser.DeliveryContext):
        pass


    # Enter a parse tree produced by DataflowParser#deliveryVal.
    def enterDeliveryVal(self, ctx:DataflowParser.DeliveryValContext):
        pass

    # Exit a parse tree produced by DataflowParser#deliveryVal.
    def exitDeliveryVal(self, ctx:DataflowParser.DeliveryValContext):
        pass


    # Enter a parse tree produced by DataflowParser#actionComponent.
    def enterActionComponent(self, ctx:DataflowParser.ActionComponentContext):
        pass

    # Exit a parse tree produced by DataflowParser#actionComponent.
    def exitActionComponent(self, ctx:DataflowParser.ActionComponentContext):
        pass


    # Enter a parse tree produced by DataflowParser#filterComponent.
    def enterFilterComponent(self, ctx:DataflowParser.FilterComponentContext):
        pass

    # Exit a parse tree produced by DataflowParser#filterComponent.
    def exitFilterComponent(self, ctx:DataflowParser.FilterComponentContext):
        pass


    # Enter a parse tree produced by DataflowParser#deriveComponent.
    def enterDeriveComponent(self, ctx:DataflowParser.DeriveComponentContext):
        pass

    # Exit a parse tree produced by DataflowParser#deriveComponent.
    def exitDeriveComponent(self, ctx:DataflowParser.DeriveComponentContext):
        pass


    # Enter a parse tree produced by DataflowParser#deriveExpr.
    def enterDeriveExpr(self, ctx:DataflowParser.DeriveExprContext):
        pass

    # Exit a parse tree produced by DataflowParser#deriveExpr.
    def exitDeriveExpr(self, ctx:DataflowParser.DeriveExprContext):
        pass


    # Enter a parse tree produced by DataflowParser#selectComponent.
    def enterSelectComponent(self, ctx:DataflowParser.SelectComponentContext):
        pass

    # Exit a parse tree produced by DataflowParser#selectComponent.
    def exitSelectComponent(self, ctx:DataflowParser.SelectComponentContext):
        pass


    # Enter a parse tree produced by DataflowParser#selectExpr.
    def enterSelectExpr(self, ctx:DataflowParser.SelectExprContext):
        pass

    # Exit a parse tree produced by DataflowParser#selectExpr.
    def exitSelectExpr(self, ctx:DataflowParser.SelectExprContext):
        pass


    # Enter a parse tree produced by DataflowParser#windowComponent.
    def enterWindowComponent(self, ctx:DataflowParser.WindowComponentContext):
        pass

    # Exit a parse tree produced by DataflowParser#windowComponent.
    def exitWindowComponent(self, ctx:DataflowParser.WindowComponentContext):
        pass


    # Enter a parse tree produced by DataflowParser#aggregateComponent.
    def enterAggregateComponent(self, ctx:DataflowParser.AggregateComponentContext):
        pass

    # Exit a parse tree produced by DataflowParser#aggregateComponent.
    def exitAggregateComponent(self, ctx:DataflowParser.AggregateComponentContext):
        pass


    # Enter a parse tree produced by DataflowParser#joinComponent.
    def enterJoinComponent(self, ctx:DataflowParser.JoinComponentContext):
        pass

    # Exit a parse tree produced by DataflowParser#joinComponent.
    def exitJoinComponent(self, ctx:DataflowParser.JoinComponentContext):
        pass


    # Enter a parse tree produced by DataflowParser#mapToStateComponent.
    def enterMapToStateComponent(self, ctx:DataflowParser.MapToStateComponentContext):
        pass

    # Exit a parse tree produced by DataflowParser#mapToStateComponent.
    def exitMapToStateComponent(self, ctx:DataflowParser.MapToStateComponentContext):
        pass


    # Enter a parse tree produced by DataflowParser#mapToDataComponent.
    def enterMapToDataComponent(self, ctx:DataflowParser.MapToDataComponentContext):
        pass

    # Exit a parse tree produced by DataflowParser#mapToDataComponent.
    def exitMapToDataComponent(self, ctx:DataflowParser.MapToDataComponentContext):
        pass


    # Enter a parse tree produced by DataflowParser#edge.
    def enterEdge(self, ctx:DataflowParser.EdgeContext):
        pass

    # Exit a parse tree produced by DataflowParser#edge.
    def exitEdge(self, ctx:DataflowParser.EdgeContext):
        pass


    # Enter a parse tree produced by DataflowParser#scheduleProp.
    def enterScheduleProp(self, ctx:DataflowParser.SchedulePropContext):
        pass

    # Exit a parse tree produced by DataflowParser#scheduleProp.
    def exitScheduleProp(self, ctx:DataflowParser.SchedulePropContext):
        pass


    # Enter a parse tree produced by DataflowParser#aggExpr.
    def enterAggExpr(self, ctx:DataflowParser.AggExprContext):
        pass

    # Exit a parse tree produced by DataflowParser#aggExpr.
    def exitAggExpr(self, ctx:DataflowParser.AggExprContext):
        pass


    # Enter a parse tree produced by DataflowParser#aggFunc.
    def enterAggFunc(self, ctx:DataflowParser.AggFuncContext):
        pass

    # Exit a parse tree produced by DataflowParser#aggFunc.
    def exitAggFunc(self, ctx:DataflowParser.AggFuncContext):
        pass


    # Enter a parse tree produced by DataflowParser#joinType.
    def enterJoinType(self, ctx:DataflowParser.JoinTypeContext):
        pass

    # Exit a parse tree produced by DataflowParser#joinType.
    def exitJoinType(self, ctx:DataflowParser.JoinTypeContext):
        pass


    # Enter a parse tree produced by DataflowParser#stateOperation.
    def enterStateOperation(self, ctx:DataflowParser.StateOperationContext):
        pass

    # Exit a parse tree produced by DataflowParser#stateOperation.
    def exitStateOperation(self, ctx:DataflowParser.StateOperationContext):
        pass


    # Enter a parse tree produced by DataflowParser#streamOperator.
    def enterStreamOperator(self, ctx:DataflowParser.StreamOperatorContext):
        pass

    # Exit a parse tree produced by DataflowParser#streamOperator.
    def exitStreamOperator(self, ctx:DataflowParser.StreamOperatorContext):
        pass


    # Enter a parse tree produced by DataflowParser#compOp.
    def enterCompOp(self, ctx:DataflowParser.CompOpContext):
        pass

    # Exit a parse tree produced by DataflowParser#compOp.
    def exitCompOp(self, ctx:DataflowParser.CompOpContext):
        pass


    # Enter a parse tree produced by DataflowParser#arithOp.
    def enterArithOp(self, ctx:DataflowParser.ArithOpContext):
        pass

    # Exit a parse tree produced by DataflowParser#arithOp.
    def exitArithOp(self, ctx:DataflowParser.ArithOpContext):
        pass


    # Enter a parse tree produced by DataflowParser#typeName.
    def enterTypeName(self, ctx:DataflowParser.TypeNameContext):
        pass

    # Exit a parse tree produced by DataflowParser#typeName.
    def exitTypeName(self, ctx:DataflowParser.TypeNameContext):
        pass


    # Enter a parse tree produced by DataflowParser#numLit.
    def enterNumLit(self, ctx:DataflowParser.NumLitContext):
        pass

    # Exit a parse tree produced by DataflowParser#numLit.
    def exitNumLit(self, ctx:DataflowParser.NumLitContext):
        pass


    # Enter a parse tree produced by DataflowParser#strLit.
    def enterStrLit(self, ctx:DataflowParser.StrLitContext):
        pass

    # Exit a parse tree produced by DataflowParser#strLit.
    def exitStrLit(self, ctx:DataflowParser.StrLitContext):
        pass


    # Enter a parse tree produced by DataflowParser#trueLit.
    def enterTrueLit(self, ctx:DataflowParser.TrueLitContext):
        pass

    # Exit a parse tree produced by DataflowParser#trueLit.
    def exitTrueLit(self, ctx:DataflowParser.TrueLitContext):
        pass


    # Enter a parse tree produced by DataflowParser#falseLit.
    def enterFalseLit(self, ctx:DataflowParser.FalseLitContext):
        pass

    # Exit a parse tree produced by DataflowParser#falseLit.
    def exitFalseLit(self, ctx:DataflowParser.FalseLitContext):
        pass


    # Enter a parse tree produced by DataflowParser#name.
    def enterName(self, ctx:DataflowParser.NameContext):
        pass

    # Exit a parse tree produced by DataflowParser#name.
    def exitName(self, ctx:DataflowParser.NameContext):
        pass


    # Enter a parse tree produced by DataflowParser#isNotNullExpr.
    def enterIsNotNullExpr(self, ctx:DataflowParser.IsNotNullExprContext):
        pass

    # Exit a parse tree produced by DataflowParser#isNotNullExpr.
    def exitIsNotNullExpr(self, ctx:DataflowParser.IsNotNullExprContext):
        pass


    # Enter a parse tree produced by DataflowParser#funcExpr.
    def enterFuncExpr(self, ctx:DataflowParser.FuncExprContext):
        pass

    # Exit a parse tree produced by DataflowParser#funcExpr.
    def exitFuncExpr(self, ctx:DataflowParser.FuncExprContext):
        pass


    # Enter a parse tree produced by DataflowParser#orExpr.
    def enterOrExpr(self, ctx:DataflowParser.OrExprContext):
        pass

    # Exit a parse tree produced by DataflowParser#orExpr.
    def exitOrExpr(self, ctx:DataflowParser.OrExprContext):
        pass


    # Enter a parse tree produced by DataflowParser#colRef.
    def enterColRef(self, ctx:DataflowParser.ColRefContext):
        pass

    # Exit a parse tree produced by DataflowParser#colRef.
    def exitColRef(self, ctx:DataflowParser.ColRefContext):
        pass


    # Enter a parse tree produced by DataflowParser#parenExpr.
    def enterParenExpr(self, ctx:DataflowParser.ParenExprContext):
        pass

    # Exit a parse tree produced by DataflowParser#parenExpr.
    def exitParenExpr(self, ctx:DataflowParser.ParenExprContext):
        pass


    # Enter a parse tree produced by DataflowParser#arithExpr.
    def enterArithExpr(self, ctx:DataflowParser.ArithExprContext):
        pass

    # Exit a parse tree produced by DataflowParser#arithExpr.
    def exitArithExpr(self, ctx:DataflowParser.ArithExprContext):
        pass


    # Enter a parse tree produced by DataflowParser#searchedCaseExpr.
    def enterSearchedCaseExpr(self, ctx:DataflowParser.SearchedCaseExprContext):
        pass

    # Exit a parse tree produced by DataflowParser#searchedCaseExpr.
    def exitSearchedCaseExpr(self, ctx:DataflowParser.SearchedCaseExprContext):
        pass


    # Enter a parse tree produced by DataflowParser#betweenExpr.
    def enterBetweenExpr(self, ctx:DataflowParser.BetweenExprContext):
        pass

    # Exit a parse tree produced by DataflowParser#betweenExpr.
    def exitBetweenExpr(self, ctx:DataflowParser.BetweenExprContext):
        pass


    # Enter a parse tree produced by DataflowParser#simpleCaseExpr.
    def enterSimpleCaseExpr(self, ctx:DataflowParser.SimpleCaseExprContext):
        pass

    # Exit a parse tree produced by DataflowParser#simpleCaseExpr.
    def exitSimpleCaseExpr(self, ctx:DataflowParser.SimpleCaseExprContext):
        pass


    # Enter a parse tree produced by DataflowParser#notExpr.
    def enterNotExpr(self, ctx:DataflowParser.NotExprContext):
        pass

    # Exit a parse tree produced by DataflowParser#notExpr.
    def exitNotExpr(self, ctx:DataflowParser.NotExprContext):
        pass


    # Enter a parse tree produced by DataflowParser#isNullExpr.
    def enterIsNullExpr(self, ctx:DataflowParser.IsNullExprContext):
        pass

    # Exit a parse tree produced by DataflowParser#isNullExpr.
    def exitIsNullExpr(self, ctx:DataflowParser.IsNullExprContext):
        pass


    # Enter a parse tree produced by DataflowParser#compExpr.
    def enterCompExpr(self, ctx:DataflowParser.CompExprContext):
        pass

    # Exit a parse tree produced by DataflowParser#compExpr.
    def exitCompExpr(self, ctx:DataflowParser.CompExprContext):
        pass


    # Enter a parse tree produced by DataflowParser#litExpr.
    def enterLitExpr(self, ctx:DataflowParser.LitExprContext):
        pass

    # Exit a parse tree produced by DataflowParser#litExpr.
    def exitLitExpr(self, ctx:DataflowParser.LitExprContext):
        pass


    # Enter a parse tree produced by DataflowParser#andExpr.
    def enterAndExpr(self, ctx:DataflowParser.AndExprContext):
        pass

    # Exit a parse tree produced by DataflowParser#andExpr.
    def exitAndExpr(self, ctx:DataflowParser.AndExprContext):
        pass


    # Enter a parse tree produced by DataflowParser#builtinFunc.
    def enterBuiltinFunc(self, ctx:DataflowParser.BuiltinFuncContext):
        pass

    # Exit a parse tree produced by DataflowParser#builtinFunc.
    def exitBuiltinFunc(self, ctx:DataflowParser.BuiltinFuncContext):
        pass



del DataflowParser