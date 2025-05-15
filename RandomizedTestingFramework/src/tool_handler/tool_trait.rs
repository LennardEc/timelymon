pub trait ToolHandler {
    fn csv_to_tool_input_format();
    fn formula_to_tool_format();
    fn execute_tool();
    fn supported_subset();
}