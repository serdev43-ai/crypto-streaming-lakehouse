resource "aws_glue_catalog_database" "this" {
  for_each     = local.layers
  name         = "${replace(local.name, "-", "_")}_${each.key}"
  description  = "Iceberg tables of the ${each.key} layer"
  location_uri = "s3://${aws_s3_bucket.this[each.key].id}/${each.key}/"
  tags         = local.tags
}

# Glue writes the first metadata.json itself. After that Spark owns the table: schema changes go
# through ALTER TABLE, and Terraform must not try to undo them.
resource "aws_glue_catalog_table" "this" {
  for_each      = local.tables
  database_name = aws_glue_catalog_database.this[each.value.namespace].name
  name          = each.value.name

  open_table_format_input {
    iceberg_input {
      metadata_operation = "CREATE"
      version            = "2"

      iceberg_table_input {
        location   = "s3://${aws_s3_bucket.this[each.value.namespace].id}/${each.value.namespace}/${each.value.name}"
        properties = each.value.properties

        schema {
          schema_id = 0
          type      = "struct"
          dynamic "fields" {
            for_each = each.value.columns
            content {
              id       = fields.value.id
              name     = fields.value.name
              type     = jsonencode(fields.value.type) # the provider expects JSON: a quoted name
              required = fields.value.required
            }
          }
        }

        dynamic "partition_spec" {
          for_each = length(each.value.partitions) > 0 ? [each.value.partitions] : []
          content {
            spec_id = 0
            dynamic "fields" {
              for_each = partition_spec.value
              content {
                field_id  = 1000 + fields.key # Iceberg numbers partition fields from 1000
                name      = fields.value.name
                transform = fields.value.transform
                source_id = one([for c in each.value.columns : c.id if c.name == fields.value.source])
              }
            }
          }
        }

        dynamic "sort_order" {
          for_each = length(each.value.sort) > 0 ? [each.value.sort] : []
          content {
            order_id = 1
            dynamic "fields" {
              for_each = sort_order.value
              content {
                source_id  = one([for c in each.value.columns : c.id if c.name == fields.value])
                transform  = "identity"
                direction  = "asc"
                null_order = "nulls-first"
              }
            }
          }
        }
      }
    }
  }

  lifecycle {
    ignore_changes = [open_table_format_input, parameters, storage_descriptor, table_type]
  }
}
