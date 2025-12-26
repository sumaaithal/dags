from typing import ClassVar, Callable
import warnings
from collections.abc import Sequence
from airflow.sdk.bases.decorator import DecoratedOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from typing import Callable, Collection, Mapping, Any
from airflow.sdk.definitions._internal.types import SET_DURING_EXECUTION
from airflow.utils.context import context_merge
from airflow.utils.operator_helpers import determine_kwargs
from airflow.sdk.definitions.context import Context
from airflow.sdk.bases.decorator import task_decorator_factory, TaskDecorator  

class _SQLDecoratedOperator(DecoratedOperator, 
                            SQLExecuteQueryOperator):
    #merging templated fields and renderers from both parents
    """Base class for SQL decorated operators."""
    template_fields: Sequence[str] = (*DecoratedOperator.template_fields,
                                     *SQLExecuteQueryOperator.template_fields)
    template_fields_renderers: ClassVar[dict[str,str]] = {**DecoratedOperator.template_fields_renderers,
                                      **SQLExecuteQueryOperator.template_fields_renderers}
    
    #how you want you use the decorator in your dags
    custom_operator_name: str = "@task.sql"

    overwrite_rtif_after_execution: bool = True

    # initialize sql decorator operator
    def __init__(self, *, 
                 python_callable:Callable, 
                 op_args:Collection[Any] | None = None,
                 op_kwargs:Mapping[str, Any] | None = None, 
                 **kwargs
                 ) -> None :
        
        if kwargs.pop("multiple_outputs", None):
            warnings.warn(f"`multiple_outputs=True` is not supported for {self.custom_operator_name} operators tasks. Ignoring",
                           UserWarning,
                           stacklevel=3)
            
        #initialize the parent classes
        super().__init__(
                        #python_callable from DecoratedOperator
                        python_callable=python_callable,
                        op_args=op_args,
                        op_kwargs=op_kwargs,
                        #sql parameter comes from SQLExecuteQueryOperator
                        sql=SET_DURING_EXECUTION,
                        multiple_outputs=False,
                        **kwargs
                         )
        
        #called when the task runs
        def execute(self, context: Context) -> Any:

            #merge context with op_kwargs and op_args 
            context_merge(context, self.op_kwargs)
            kwargs = determine_kwargs(python_callable, self.op_args, context)

            #step 2
            #it will have the sql query - fetches what python_callable returns
            self.sql = self.python_callable(*self.op_args, **kwargs)


            #check if sql is a non-empty string
            if not isinstance(self.sql, str) or self.sql.strip() == "":
                raise TypeError("The returned value from the taskflow function must be a non-empty SQL string.")
            
            context['ti'].render_templates()

            #step 3
            #execute the query using sqlqueryoperator
            return super().execute(context)
        
def sql_task(python_callable: Callable | None = None, **kwargs) -> TaskDecorator:
    return task_decorator_factory( 
        #step1
        python_callable=python_callable,
        decorated_operator_class=_SQLDecoratedOperator,
        **kwargs,
    )


# @task.sql 
# def my_task():
#     return "SELECT * FROM my_table;"