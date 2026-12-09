from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        ("abstract_block_dumper", "0006_taskattempt_give_up"),
    ]

    operations = [
        migrations.AddField(
            model_name="taskattempt",
            name="archive_after",
            field=models.DateTimeField(blank=True, null=True),
        ),
    ]
