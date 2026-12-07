"""Trips: transport runs with stops, shipments and package hand-over."""

import sqlalchemy as sa

from alembic import op

revision = "b5d2e7a91c34"
down_revision = "a3c91e5d7b20"
branch_labels = None
depends_on = None


def _fk(col, target, ondelete=None, nullable=True):
    return sa.Column(col, sa.Integer, sa.ForeignKey(target, ondelete=ondelete), nullable=nullable)


def upgrade():
    op.create_table(
        "trip",
        sa.Column("id", sa.Integer, primary_key=True),
        sa.Column("planned_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("kind", sa.String(16), nullable=False, server_default="own"),
        sa.Column("status", sa.String(16), nullable=False, server_default="planned"),
        _fk("carrier_id", "transportcarrier.id", "SET NULL"),
        _fk("vehicle_id", "transportvehicle.id", "SET NULL"),
        _fk("driver_id", "transportdriver.id", "SET NULL"),
        sa.Column("notes", sa.Text),
        sa.Column("loading_closed_at", sa.DateTime(timezone=True)),
        _fk("loading_closed_by_user_id", "app_user.id", "SET NULL"),
        sa.Column("loading_close_note", sa.String(500)),
        sa.Column("departed_at", sa.DateTime(timezone=True)),
        sa.Column("completed_at", sa.DateTime(timezone=True)),
        sa.Column("created_at", sa.DateTime(timezone=True)),
        _fk("created_by_user_id", "app_user.id", "SET NULL"),
    )
    op.create_index("ix_trip_planned_at", "trip", ["planned_at"])
    op.create_index("ix_trip_status", "trip", ["status"])
    op.create_table(
        "tripstop",
        sa.Column("id", sa.Integer, primary_key=True),
        _fk("trip_id", "trip.id", "CASCADE", nullable=False),
        sa.Column("sequence", sa.Integer, nullable=False, server_default="1"),
        _fk("customer_id", "customer.id", "SET NULL"),
        _fk("address_id", "transportaddress.id", "SET NULL"),
        sa.Column("comment", sa.String(500)),
    )
    op.create_index("ix_tripstop_trip_id", "tripstop", ["trip_id"])
    op.create_table(
        "tripshipment",
        sa.Column("id", sa.Integer, primary_key=True),
        _fk("trip_id", "trip.id", "CASCADE", nullable=False),
        _fk("shipment_id", "shipmentdocument.id", "CASCADE", nullable=False),
        _fk("stop_id", "tripstop.id", "SET NULL"),
        sa.UniqueConstraint("shipment_id", name="uq_trip_shipment_once"),
    )
    op.create_index("ix_tripshipment_trip_id", "tripshipment", ["trip_id"])
    op.create_index("ix_tripshipment_shipment_id", "tripshipment", ["shipment_id"])
    op.create_table(
        "trippackage",
        sa.Column("id", sa.Integer, primary_key=True),
        _fk("trip_id", "trip.id", "CASCADE", nullable=False),
        _fk("package_id", "stockorderpackage.id", "CASCADE", nullable=False),
        _fk("shipment_id", "shipmentdocument.id", "SET NULL"),
        sa.Column("loaded_at", sa.DateTime(timezone=True)),
        _fk("loaded_by_user_id", "app_user.id", "SET NULL"),
        sa.Column("handed_over_at", sa.DateTime(timezone=True)),
        sa.Column("received_by", sa.String(255)),
        sa.Column("delivery_result", sa.String(16)),
        sa.Column("delivery_note", sa.String(500)),
        sa.UniqueConstraint("package_id", name="uq_trip_package_once"),
    )
    op.create_index("ix_trippackage_trip_id", "trippackage", ["trip_id"])
    op.create_index("ix_trippackage_package_id", "trippackage", ["package_id"])
    op.add_column("etrnwaybill", _fk("trip_id", "trip.id", "SET NULL"))
    op.create_index("ix_etrnwaybill_trip_id", "etrnwaybill", ["trip_id"])


def downgrade():
    op.drop_index("ix_etrnwaybill_trip_id", table_name="etrnwaybill")
    op.drop_column("etrnwaybill", "trip_id")
    op.drop_table("trippackage")
    op.drop_table("tripshipment")
    op.drop_table("tripstop")
    op.drop_table("trip")
