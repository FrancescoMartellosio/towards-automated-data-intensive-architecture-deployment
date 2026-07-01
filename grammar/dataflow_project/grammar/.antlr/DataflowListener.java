// Generated from /home/viperarossa/poli/thesis/grammar/dataflow_project/grammar/Dataflow.g4 by ANTLR 4.13.1
import org.antlr.v4.runtime.tree.ParseTreeListener;

/**
 * This interface defines a complete listener for a parse tree produced by
 * {@link DataflowParser}.
 */
public interface DataflowListener extends ParseTreeListener {
	/**
	 * Enter a parse tree produced by {@link DataflowParser#dataflow}.
	 * @param ctx the parse tree
	 */
	void enterDataflow(DataflowParser.DataflowContext ctx);
	/**
	 * Exit a parse tree produced by {@link DataflowParser#dataflow}.
	 * @param ctx the parse tree
	 */
	void exitDataflow(DataflowParser.DataflowContext ctx);
	/**
	 * Enter a parse tree produced by {@link DataflowParser#producer}.
	 * @param ctx the parse tree
	 */
	void enterProducer(DataflowParser.ProducerContext ctx);
	/**
	 * Exit a parse tree produced by {@link DataflowParser#producer}.
	 * @param ctx the parse tree
	 */
	void exitProducer(DataflowParser.ProducerContext ctx);
	/**
	 * Enter a parse tree produced by {@link DataflowParser#schema}.
	 * @param ctx the parse tree
	 */
	void enterSchema(DataflowParser.SchemaContext ctx);
	/**
	 * Exit a parse tree produced by {@link DataflowParser#schema}.
	 * @param ctx the parse tree
	 */
	void exitSchema(DataflowParser.SchemaContext ctx);
	/**
	 * Enter a parse tree produced by {@link DataflowParser#fieldDef}.
	 * @param ctx the parse tree
	 */
	void enterFieldDef(DataflowParser.FieldDefContext ctx);
	/**
	 * Exit a parse tree produced by {@link DataflowParser#fieldDef}.
	 * @param ctx the parse tree
	 */
	void exitFieldDef(DataflowParser.FieldDefContext ctx);
	/**
	 * Enter a parse tree produced by {@link DataflowParser#consumer}.
	 * @param ctx the parse tree
	 */
	void enterConsumer(DataflowParser.ConsumerContext ctx);
	/**
	 * Exit a parse tree produced by {@link DataflowParser#consumer}.
	 * @param ctx the parse tree
	 */
	void exitConsumer(DataflowParser.ConsumerContext ctx);
	/**
	 * Enter a parse tree produced by {@link DataflowParser#type}.
	 * @param ctx the parse tree
	 */
	void enterType(DataflowParser.TypeContext ctx);
	/**
	 * Exit a parse tree produced by {@link DataflowParser#type}.
	 * @param ctx the parse tree
	 */
	void exitType(DataflowParser.TypeContext ctx);
	/**
	 * Enter a parse tree produced by {@link DataflowParser#frequency}.
	 * @param ctx the parse tree
	 */
	void enterFrequency(DataflowParser.FrequencyContext ctx);
	/**
	 * Exit a parse tree produced by {@link DataflowParser#frequency}.
	 * @param ctx the parse tree
	 */
	void exitFrequency(DataflowParser.FrequencyContext ctx);
	/**
	 * Enter a parse tree produced by {@link DataflowParser#frequencyVal}.
	 * @param ctx the parse tree
	 */
	void enterFrequencyVal(DataflowParser.FrequencyValContext ctx);
	/**
	 * Exit a parse tree produced by {@link DataflowParser#frequencyVal}.
	 * @param ctx the parse tree
	 */
	void exitFrequencyVal(DataflowParser.FrequencyValContext ctx);
	/**
	 * Enter a parse tree produced by {@link DataflowParser#delivery}.
	 * @param ctx the parse tree
	 */
	void enterDelivery(DataflowParser.DeliveryContext ctx);
	/**
	 * Exit a parse tree produced by {@link DataflowParser#delivery}.
	 * @param ctx the parse tree
	 */
	void exitDelivery(DataflowParser.DeliveryContext ctx);
	/**
	 * Enter a parse tree produced by {@link DataflowParser#deliveryVal}.
	 * @param ctx the parse tree
	 */
	void enterDeliveryVal(DataflowParser.DeliveryValContext ctx);
	/**
	 * Exit a parse tree produced by {@link DataflowParser#deliveryVal}.
	 * @param ctx the parse tree
	 */
	void exitDeliveryVal(DataflowParser.DeliveryValContext ctx);
	/**
	 * Enter a parse tree produced by {@link DataflowParser#actionComponent}.
	 * @param ctx the parse tree
	 */
	void enterActionComponent(DataflowParser.ActionComponentContext ctx);
	/**
	 * Exit a parse tree produced by {@link DataflowParser#actionComponent}.
	 * @param ctx the parse tree
	 */
	void exitActionComponent(DataflowParser.ActionComponentContext ctx);
	/**
	 * Enter a parse tree produced by {@link DataflowParser#filterComponent}.
	 * @param ctx the parse tree
	 */
	void enterFilterComponent(DataflowParser.FilterComponentContext ctx);
	/**
	 * Exit a parse tree produced by {@link DataflowParser#filterComponent}.
	 * @param ctx the parse tree
	 */
	void exitFilterComponent(DataflowParser.FilterComponentContext ctx);
	/**
	 * Enter a parse tree produced by {@link DataflowParser#deriveComponent}.
	 * @param ctx the parse tree
	 */
	void enterDeriveComponent(DataflowParser.DeriveComponentContext ctx);
	/**
	 * Exit a parse tree produced by {@link DataflowParser#deriveComponent}.
	 * @param ctx the parse tree
	 */
	void exitDeriveComponent(DataflowParser.DeriveComponentContext ctx);
	/**
	 * Enter a parse tree produced by {@link DataflowParser#deriveExpr}.
	 * @param ctx the parse tree
	 */
	void enterDeriveExpr(DataflowParser.DeriveExprContext ctx);
	/**
	 * Exit a parse tree produced by {@link DataflowParser#deriveExpr}.
	 * @param ctx the parse tree
	 */
	void exitDeriveExpr(DataflowParser.DeriveExprContext ctx);
	/**
	 * Enter a parse tree produced by {@link DataflowParser#selectComponent}.
	 * @param ctx the parse tree
	 */
	void enterSelectComponent(DataflowParser.SelectComponentContext ctx);
	/**
	 * Exit a parse tree produced by {@link DataflowParser#selectComponent}.
	 * @param ctx the parse tree
	 */
	void exitSelectComponent(DataflowParser.SelectComponentContext ctx);
	/**
	 * Enter a parse tree produced by {@link DataflowParser#selectExpr}.
	 * @param ctx the parse tree
	 */
	void enterSelectExpr(DataflowParser.SelectExprContext ctx);
	/**
	 * Exit a parse tree produced by {@link DataflowParser#selectExpr}.
	 * @param ctx the parse tree
	 */
	void exitSelectExpr(DataflowParser.SelectExprContext ctx);
	/**
	 * Enter a parse tree produced by {@link DataflowParser#windowComponent}.
	 * @param ctx the parse tree
	 */
	void enterWindowComponent(DataflowParser.WindowComponentContext ctx);
	/**
	 * Exit a parse tree produced by {@link DataflowParser#windowComponent}.
	 * @param ctx the parse tree
	 */
	void exitWindowComponent(DataflowParser.WindowComponentContext ctx);
	/**
	 * Enter a parse tree produced by {@link DataflowParser#aggregateComponent}.
	 * @param ctx the parse tree
	 */
	void enterAggregateComponent(DataflowParser.AggregateComponentContext ctx);
	/**
	 * Exit a parse tree produced by {@link DataflowParser#aggregateComponent}.
	 * @param ctx the parse tree
	 */
	void exitAggregateComponent(DataflowParser.AggregateComponentContext ctx);
	/**
	 * Enter a parse tree produced by {@link DataflowParser#joinComponent}.
	 * @param ctx the parse tree
	 */
	void enterJoinComponent(DataflowParser.JoinComponentContext ctx);
	/**
	 * Exit a parse tree produced by {@link DataflowParser#joinComponent}.
	 * @param ctx the parse tree
	 */
	void exitJoinComponent(DataflowParser.JoinComponentContext ctx);
	/**
	 * Enter a parse tree produced by {@link DataflowParser#mapToStateComponent}.
	 * @param ctx the parse tree
	 */
	void enterMapToStateComponent(DataflowParser.MapToStateComponentContext ctx);
	/**
	 * Exit a parse tree produced by {@link DataflowParser#mapToStateComponent}.
	 * @param ctx the parse tree
	 */
	void exitMapToStateComponent(DataflowParser.MapToStateComponentContext ctx);
	/**
	 * Enter a parse tree produced by {@link DataflowParser#mapToDataComponent}.
	 * @param ctx the parse tree
	 */
	void enterMapToDataComponent(DataflowParser.MapToDataComponentContext ctx);
	/**
	 * Exit a parse tree produced by {@link DataflowParser#mapToDataComponent}.
	 * @param ctx the parse tree
	 */
	void exitMapToDataComponent(DataflowParser.MapToDataComponentContext ctx);
	/**
	 * Enter a parse tree produced by {@link DataflowParser#edge}.
	 * @param ctx the parse tree
	 */
	void enterEdge(DataflowParser.EdgeContext ctx);
	/**
	 * Exit a parse tree produced by {@link DataflowParser#edge}.
	 * @param ctx the parse tree
	 */
	void exitEdge(DataflowParser.EdgeContext ctx);
	/**
	 * Enter a parse tree produced by {@link DataflowParser#scheduleProp}.
	 * @param ctx the parse tree
	 */
	void enterScheduleProp(DataflowParser.SchedulePropContext ctx);
	/**
	 * Exit a parse tree produced by {@link DataflowParser#scheduleProp}.
	 * @param ctx the parse tree
	 */
	void exitScheduleProp(DataflowParser.SchedulePropContext ctx);
	/**
	 * Enter a parse tree produced by {@link DataflowParser#aggExpr}.
	 * @param ctx the parse tree
	 */
	void enterAggExpr(DataflowParser.AggExprContext ctx);
	/**
	 * Exit a parse tree produced by {@link DataflowParser#aggExpr}.
	 * @param ctx the parse tree
	 */
	void exitAggExpr(DataflowParser.AggExprContext ctx);
	/**
	 * Enter a parse tree produced by {@link DataflowParser#aggFunc}.
	 * @param ctx the parse tree
	 */
	void enterAggFunc(DataflowParser.AggFuncContext ctx);
	/**
	 * Exit a parse tree produced by {@link DataflowParser#aggFunc}.
	 * @param ctx the parse tree
	 */
	void exitAggFunc(DataflowParser.AggFuncContext ctx);
	/**
	 * Enter a parse tree produced by {@link DataflowParser#joinType}.
	 * @param ctx the parse tree
	 */
	void enterJoinType(DataflowParser.JoinTypeContext ctx);
	/**
	 * Exit a parse tree produced by {@link DataflowParser#joinType}.
	 * @param ctx the parse tree
	 */
	void exitJoinType(DataflowParser.JoinTypeContext ctx);
	/**
	 * Enter a parse tree produced by {@link DataflowParser#stateOperation}.
	 * @param ctx the parse tree
	 */
	void enterStateOperation(DataflowParser.StateOperationContext ctx);
	/**
	 * Exit a parse tree produced by {@link DataflowParser#stateOperation}.
	 * @param ctx the parse tree
	 */
	void exitStateOperation(DataflowParser.StateOperationContext ctx);
	/**
	 * Enter a parse tree produced by {@link DataflowParser#streamOperator}.
	 * @param ctx the parse tree
	 */
	void enterStreamOperator(DataflowParser.StreamOperatorContext ctx);
	/**
	 * Exit a parse tree produced by {@link DataflowParser#streamOperator}.
	 * @param ctx the parse tree
	 */
	void exitStreamOperator(DataflowParser.StreamOperatorContext ctx);
	/**
	 * Enter a parse tree produced by {@link DataflowParser#compOp}.
	 * @param ctx the parse tree
	 */
	void enterCompOp(DataflowParser.CompOpContext ctx);
	/**
	 * Exit a parse tree produced by {@link DataflowParser#compOp}.
	 * @param ctx the parse tree
	 */
	void exitCompOp(DataflowParser.CompOpContext ctx);
	/**
	 * Enter a parse tree produced by {@link DataflowParser#arithOp}.
	 * @param ctx the parse tree
	 */
	void enterArithOp(DataflowParser.ArithOpContext ctx);
	/**
	 * Exit a parse tree produced by {@link DataflowParser#arithOp}.
	 * @param ctx the parse tree
	 */
	void exitArithOp(DataflowParser.ArithOpContext ctx);
	/**
	 * Enter a parse tree produced by {@link DataflowParser#typeName}.
	 * @param ctx the parse tree
	 */
	void enterTypeName(DataflowParser.TypeNameContext ctx);
	/**
	 * Exit a parse tree produced by {@link DataflowParser#typeName}.
	 * @param ctx the parse tree
	 */
	void exitTypeName(DataflowParser.TypeNameContext ctx);
	/**
	 * Enter a parse tree produced by the {@code numLit}
	 * labeled alternative in {@link DataflowParser#literal}.
	 * @param ctx the parse tree
	 */
	void enterNumLit(DataflowParser.NumLitContext ctx);
	/**
	 * Exit a parse tree produced by the {@code numLit}
	 * labeled alternative in {@link DataflowParser#literal}.
	 * @param ctx the parse tree
	 */
	void exitNumLit(DataflowParser.NumLitContext ctx);
	/**
	 * Enter a parse tree produced by the {@code strLit}
	 * labeled alternative in {@link DataflowParser#literal}.
	 * @param ctx the parse tree
	 */
	void enterStrLit(DataflowParser.StrLitContext ctx);
	/**
	 * Exit a parse tree produced by the {@code strLit}
	 * labeled alternative in {@link DataflowParser#literal}.
	 * @param ctx the parse tree
	 */
	void exitStrLit(DataflowParser.StrLitContext ctx);
	/**
	 * Enter a parse tree produced by the {@code trueLit}
	 * labeled alternative in {@link DataflowParser#literal}.
	 * @param ctx the parse tree
	 */
	void enterTrueLit(DataflowParser.TrueLitContext ctx);
	/**
	 * Exit a parse tree produced by the {@code trueLit}
	 * labeled alternative in {@link DataflowParser#literal}.
	 * @param ctx the parse tree
	 */
	void exitTrueLit(DataflowParser.TrueLitContext ctx);
	/**
	 * Enter a parse tree produced by the {@code falseLit}
	 * labeled alternative in {@link DataflowParser#literal}.
	 * @param ctx the parse tree
	 */
	void enterFalseLit(DataflowParser.FalseLitContext ctx);
	/**
	 * Exit a parse tree produced by the {@code falseLit}
	 * labeled alternative in {@link DataflowParser#literal}.
	 * @param ctx the parse tree
	 */
	void exitFalseLit(DataflowParser.FalseLitContext ctx);
	/**
	 * Enter a parse tree produced by {@link DataflowParser#name}.
	 * @param ctx the parse tree
	 */
	void enterName(DataflowParser.NameContext ctx);
	/**
	 * Exit a parse tree produced by {@link DataflowParser#name}.
	 * @param ctx the parse tree
	 */
	void exitName(DataflowParser.NameContext ctx);
	/**
	 * Enter a parse tree produced by the {@code isNotNullExpr}
	 * labeled alternative in {@link DataflowParser#expression}.
	 * @param ctx the parse tree
	 */
	void enterIsNotNullExpr(DataflowParser.IsNotNullExprContext ctx);
	/**
	 * Exit a parse tree produced by the {@code isNotNullExpr}
	 * labeled alternative in {@link DataflowParser#expression}.
	 * @param ctx the parse tree
	 */
	void exitIsNotNullExpr(DataflowParser.IsNotNullExprContext ctx);
	/**
	 * Enter a parse tree produced by the {@code funcExpr}
	 * labeled alternative in {@link DataflowParser#expression}.
	 * @param ctx the parse tree
	 */
	void enterFuncExpr(DataflowParser.FuncExprContext ctx);
	/**
	 * Exit a parse tree produced by the {@code funcExpr}
	 * labeled alternative in {@link DataflowParser#expression}.
	 * @param ctx the parse tree
	 */
	void exitFuncExpr(DataflowParser.FuncExprContext ctx);
	/**
	 * Enter a parse tree produced by the {@code orExpr}
	 * labeled alternative in {@link DataflowParser#expression}.
	 * @param ctx the parse tree
	 */
	void enterOrExpr(DataflowParser.OrExprContext ctx);
	/**
	 * Exit a parse tree produced by the {@code orExpr}
	 * labeled alternative in {@link DataflowParser#expression}.
	 * @param ctx the parse tree
	 */
	void exitOrExpr(DataflowParser.OrExprContext ctx);
	/**
	 * Enter a parse tree produced by the {@code colRef}
	 * labeled alternative in {@link DataflowParser#expression}.
	 * @param ctx the parse tree
	 */
	void enterColRef(DataflowParser.ColRefContext ctx);
	/**
	 * Exit a parse tree produced by the {@code colRef}
	 * labeled alternative in {@link DataflowParser#expression}.
	 * @param ctx the parse tree
	 */
	void exitColRef(DataflowParser.ColRefContext ctx);
	/**
	 * Enter a parse tree produced by the {@code parenExpr}
	 * labeled alternative in {@link DataflowParser#expression}.
	 * @param ctx the parse tree
	 */
	void enterParenExpr(DataflowParser.ParenExprContext ctx);
	/**
	 * Exit a parse tree produced by the {@code parenExpr}
	 * labeled alternative in {@link DataflowParser#expression}.
	 * @param ctx the parse tree
	 */
	void exitParenExpr(DataflowParser.ParenExprContext ctx);
	/**
	 * Enter a parse tree produced by the {@code arithExpr}
	 * labeled alternative in {@link DataflowParser#expression}.
	 * @param ctx the parse tree
	 */
	void enterArithExpr(DataflowParser.ArithExprContext ctx);
	/**
	 * Exit a parse tree produced by the {@code arithExpr}
	 * labeled alternative in {@link DataflowParser#expression}.
	 * @param ctx the parse tree
	 */
	void exitArithExpr(DataflowParser.ArithExprContext ctx);
	/**
	 * Enter a parse tree produced by the {@code searchedCaseExpr}
	 * labeled alternative in {@link DataflowParser#expression}.
	 * @param ctx the parse tree
	 */
	void enterSearchedCaseExpr(DataflowParser.SearchedCaseExprContext ctx);
	/**
	 * Exit a parse tree produced by the {@code searchedCaseExpr}
	 * labeled alternative in {@link DataflowParser#expression}.
	 * @param ctx the parse tree
	 */
	void exitSearchedCaseExpr(DataflowParser.SearchedCaseExprContext ctx);
	/**
	 * Enter a parse tree produced by the {@code betweenExpr}
	 * labeled alternative in {@link DataflowParser#expression}.
	 * @param ctx the parse tree
	 */
	void enterBetweenExpr(DataflowParser.BetweenExprContext ctx);
	/**
	 * Exit a parse tree produced by the {@code betweenExpr}
	 * labeled alternative in {@link DataflowParser#expression}.
	 * @param ctx the parse tree
	 */
	void exitBetweenExpr(DataflowParser.BetweenExprContext ctx);
	/**
	 * Enter a parse tree produced by the {@code simpleCaseExpr}
	 * labeled alternative in {@link DataflowParser#expression}.
	 * @param ctx the parse tree
	 */
	void enterSimpleCaseExpr(DataflowParser.SimpleCaseExprContext ctx);
	/**
	 * Exit a parse tree produced by the {@code simpleCaseExpr}
	 * labeled alternative in {@link DataflowParser#expression}.
	 * @param ctx the parse tree
	 */
	void exitSimpleCaseExpr(DataflowParser.SimpleCaseExprContext ctx);
	/**
	 * Enter a parse tree produced by the {@code notExpr}
	 * labeled alternative in {@link DataflowParser#expression}.
	 * @param ctx the parse tree
	 */
	void enterNotExpr(DataflowParser.NotExprContext ctx);
	/**
	 * Exit a parse tree produced by the {@code notExpr}
	 * labeled alternative in {@link DataflowParser#expression}.
	 * @param ctx the parse tree
	 */
	void exitNotExpr(DataflowParser.NotExprContext ctx);
	/**
	 * Enter a parse tree produced by the {@code isNullExpr}
	 * labeled alternative in {@link DataflowParser#expression}.
	 * @param ctx the parse tree
	 */
	void enterIsNullExpr(DataflowParser.IsNullExprContext ctx);
	/**
	 * Exit a parse tree produced by the {@code isNullExpr}
	 * labeled alternative in {@link DataflowParser#expression}.
	 * @param ctx the parse tree
	 */
	void exitIsNullExpr(DataflowParser.IsNullExprContext ctx);
	/**
	 * Enter a parse tree produced by the {@code compExpr}
	 * labeled alternative in {@link DataflowParser#expression}.
	 * @param ctx the parse tree
	 */
	void enterCompExpr(DataflowParser.CompExprContext ctx);
	/**
	 * Exit a parse tree produced by the {@code compExpr}
	 * labeled alternative in {@link DataflowParser#expression}.
	 * @param ctx the parse tree
	 */
	void exitCompExpr(DataflowParser.CompExprContext ctx);
	/**
	 * Enter a parse tree produced by the {@code litExpr}
	 * labeled alternative in {@link DataflowParser#expression}.
	 * @param ctx the parse tree
	 */
	void enterLitExpr(DataflowParser.LitExprContext ctx);
	/**
	 * Exit a parse tree produced by the {@code litExpr}
	 * labeled alternative in {@link DataflowParser#expression}.
	 * @param ctx the parse tree
	 */
	void exitLitExpr(DataflowParser.LitExprContext ctx);
	/**
	 * Enter a parse tree produced by the {@code andExpr}
	 * labeled alternative in {@link DataflowParser#expression}.
	 * @param ctx the parse tree
	 */
	void enterAndExpr(DataflowParser.AndExprContext ctx);
	/**
	 * Exit a parse tree produced by the {@code andExpr}
	 * labeled alternative in {@link DataflowParser#expression}.
	 * @param ctx the parse tree
	 */
	void exitAndExpr(DataflowParser.AndExprContext ctx);
	/**
	 * Enter a parse tree produced by {@link DataflowParser#builtinFunc}.
	 * @param ctx the parse tree
	 */
	void enterBuiltinFunc(DataflowParser.BuiltinFuncContext ctx);
	/**
	 * Exit a parse tree produced by {@link DataflowParser#builtinFunc}.
	 * @param ctx the parse tree
	 */
	void exitBuiltinFunc(DataflowParser.BuiltinFuncContext ctx);
}