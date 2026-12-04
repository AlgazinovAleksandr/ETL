{% macro catalog_number(raw_value) -%}
    case
        when {{ raw_value }} ~ '^[[:space:]]*[+-]?([0-9]+([.][0-9]*)?|[.][0-9]+)([eE][+-]?[0-9]+)?[[:space:]]*$'
            and pg_input_is_valid({{ raw_value }}, 'numeric')
        then ({{ raw_value }})::numeric
    end
{%- endmacro %}
