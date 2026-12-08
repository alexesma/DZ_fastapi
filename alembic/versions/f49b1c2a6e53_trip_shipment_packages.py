"""Allow a trip to track boxes packed directly in a realization."""

import sqlalchemy as sa

from alembic import op

revision = "f49b1c2a6e53"
down_revision = "b5d2e7a91c34"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("trippackage", sa.Column("shipment_package_id", sa.Integer()))
    op.create_foreign_key(
        "fk_trippackage_shipment_package", "trippackage", "shipmentpackage",
        ["shipment_package_id"], ["id"], ondelete="RESTRICT",
    )
    op.create_unique_constraint(
        "uq_trip_shipment_package_once", "trippackage", ["shipment_package_id"],
    )
    op.alter_column("trippackage", "package_id", existing_type=sa.Integer(), nullable=True)
    op.create_check_constraint(
        "ck_trip_package_source", "trippackage",
        "(package_id IS NULL) <> (shipment_package_id IS NULL)",
    )

    op.execute(
        """
        INSERT INTO trippackage (trip_id, shipment_id, shipment_package_id)
        SELECT link.trip_id, link.shipment_id, box.id
        FROM tripshipment link
        JOIN trip run ON run.id = link.trip_id
        JOIN shipmentdocument doc ON doc.id = link.shipment_id
        JOIN shipmentpackage box ON box.document_id = doc.id
        WHERE run.status IN ('planned', 'loading')
          AND doc.assembly_managed AND doc.status = 'posted' AND box.sealed_at IS NOT NULL
          AND NOT EXISTS (
              SELECT 1 FROM shipmentpackage unsealed
              WHERE unsealed.document_id = doc.id AND unsealed.sealed_at IS NULL
          )
          AND NOT EXISTS (
              SELECT 1 FROM trippackage old
              WHERE old.trip_id = link.trip_id AND old.shipment_id = link.shipment_id
          )
        """
    )


def downgrade():
    op.execute(
        """
        DO $$
        BEGIN
            IF EXISTS (SELECT 1 FROM trippackage WHERE shipment_package_id IS NOT NULL) THEN
                RAISE EXCEPTION 'Cannot downgrade while trips reference realization boxes';
            END IF;
        END $$;
        """
    )
    op.drop_constraint("ck_trip_package_source", "trippackage", type_="check")
    op.alter_column("trippackage", "package_id", existing_type=sa.Integer(), nullable=False)
    op.drop_constraint("uq_trip_shipment_package_once", "trippackage", type_="unique")
    op.drop_constraint("fk_trippackage_shipment_package", "trippackage", type_="foreignkey")
    op.drop_column("trippackage", "shipment_package_id")
