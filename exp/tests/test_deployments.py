import unittest
from unittest.mock import AsyncMock

import prefect

from _run._exp import Deployment, Flows


class DeploymentConfigurationTests(unittest.TestCase):

    def test_defaults_to_worker_starting_directory(self):
        first = Deployment(name="a100", work_pool_name="a100")
        second = Deployment(name="other", work_pool_name="other")

        self.assertEqual(first.parameters, {})
        self.assertEqual(first.job_variables, {"working_dir": "."})
        self.assertIsNot(first.parameters, second.parameters)
        self.assertIsNot(first.job_variables, second.job_variables)

    def test_selects_deployment_by_name(self):
        deployments = [
            Deployment(name="a100", work_pool_name="a100"),
            Deployment(name="mi100", work_pool_name="mi100"),
        ]

        selected = Flows.select_deployment(deployments, "a100")

        self.assertEqual(selected.work_pool_name, "a100")

    def test_unknown_deployment_lists_available_names(self):
        deployments = [Deployment(name="a100", work_pool_name="a100")]

        with self.assertRaisesRegex(
            ValueError, "unknown deployment: missing; available deployments: a100"
        ):
            Flows.select_deployment(deployments, "missing")

    def test_rejects_duplicate_deployment_names(self):
        deployments = [
            Deployment(name="a100", work_pool_name="a100"),
            Deployment(name="a100", work_pool_name="another"),
        ]

        with self.assertRaisesRegex(ValueError, "duplicate deployment: a100"):
            Flows.select_deployment(deployments, "a100")


class DeploymentExecutionTests(unittest.IsolatedAsyncioTestCase):

    async def test_deploys_existing_flow_without_local_source(self):
        @prefect.flow
        async def example(worker: str, space: dict[str, list]):
            pass

        example.deploy = AsyncMock()
        deployment = Deployment(
            name="a100",
            work_pool_name="a100",
            parameters={"worker": "a100"},
        )
        flows = Flows("tests.fake", "test")

        await flows.deploy(example, deployment)

        kwargs = example.deploy.await_args.kwargs
        self.assertEqual(kwargs["name"], "a100")
        self.assertEqual(kwargs["work_pool_name"], "a100")
        self.assertEqual(kwargs["parameters"], {"worker": "a100"})
        self.assertEqual(kwargs["job_variables"], {"working_dir": "."})
        self.assertEqual(kwargs["entrypoint_type"].value, "module_path")

    def test_binds_deployment_and_runtime_parameters(self):
        @prefect.flow
        async def example(worker: str, space: dict[str, list]):
            pass

        deployment = Deployment(
            name="a100",
            work_pool_name="a100",
            parameters={"worker": "a100"},
        )

        parameters = Flows.call_parameters(
            example, deployment, (), {"space": {"scale": ["S", "M"]}}
        )

        self.assertEqual(
            parameters,
            {"worker": "a100", "space": {"scale": ["S", "M"]}},
        )

    async def test_deploys_all_registered_flows_from_configuration(self):
        flows = Flows("tests.fake", "test")

        @flows.wrap
        async def first():
            pass

        @flows.wrap
        async def second():
            pass

        first_deployment = Deployment(name="one", work_pool_name="pool-one")
        second_deployment = Deployment(name="two", work_pool_name="pool-two")
        flows.deploy = AsyncMock()

        await flows.deploy_all(
            {
                "first": [first_deployment],
                "second": [second_deployment],
            }
        )

        self.assertEqual(
            flows.deploy.await_args_list,
            [
                unittest.mock.call(first, first_deployment),
                unittest.mock.call(second, second_deployment),
            ],
        )


if __name__ == "__main__":
    unittest.main()
