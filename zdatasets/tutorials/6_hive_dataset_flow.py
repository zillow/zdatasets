import pandas as pd
from metaflow import FlowSpec, step

from zdatasets import Dataset, Mode
from zdatasets.metaflow import DatasetParameter
from zdatasets.plugins import HiveDataset, HiveOptions


# Can also invoke from CLI:
#  > python zdatasets/tutorials/6_hive_dataset_flow.py run \
#    --zpids_dataset '{"name": "ZpidsDataset", "mode": "READ_WRITE", "options": {"type": "HiveOptions", \
#    "hive_table_name": "zpids_dataset", "partition_by": "region"}}'


class HiveDatasetFlow(FlowSpec):
    zpids_dataset = DatasetParameter(
        "zpids_dataset",
        default=Dataset(
            name="ZpidsDataset",
            options=HiveOptions(partition_by="region,run_id"),
            mode=Mode.READ_WRITE,
        ),
    )

    @step
    def start(self):
        df = pd.DataFrame({"region": ["A", "A", "A", "B", "B", "B"], "zpid": [1, 2, 3, 4, 5, 6]})
        print("saving data_frame: \n", df.to_string(index=False))

        # Example of writing to a dataset
        self.zpids_dataset.write(df)

        # save this as an output dataset
        self.output_dataset: HiveDataset = self.zpids_dataset
        read_df: pd.DataFrame = self.output_dataset.to_spark_pandas(partitions=dict(region="A")).to_pandas()
        print(f"{read_df.to_string(index=False)=}")

        self.next(self.end)

    @step
    def end(self):
        print(f"I have dataset: {self.output_dataset=}")


if __name__ == "__main__":
    HiveDatasetFlow()
