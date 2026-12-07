CREATE SUBSCRIPTION ref_sub_{{region_slug}}
    CONNECTION '{{coordinator_conninfo}}'
    PUBLICATION ref_pub
    WITH (copy_data = true, create_slot = true, slot_name = 'ref_sub_{{region_slug}}');
