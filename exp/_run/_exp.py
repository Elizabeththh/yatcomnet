"""_run._exp 实验支持模块

整套模式设计的关键取舍在于 - 在保持极低代码开发量的同时, 取得尽可能舒服的交互体验.
我们希望我们的实验像一个精心设计的应用一样好用, 但如果要为此付出很高的开发精力成本,
我们又是不愿意的.

Prefect 的最佳实践总结:

1.  所有可能被重复运行的过程都要做成 `@flow`, 并且应尽可能使函数体简洁,
    将主体逻辑放在其它库模块的 @tool 里.
2.  所有 flow 必须集中定义在一个可导入的 Python 模块里, 直接运行的零散脚本不能被
    multiprocessing 运行, 因此不能创建为 Deployment 交给 Worker Pool.
3.  所有 tool 边界处的类型 (参数/返回值) 都应该可被 JSON 序列化 (使用 Pydantic),
    否则缓存会失效, 可以使用下方的工具基类处理不可序列化的类型.
4.  那些结果只与产物有关的 tool 一般设为 TASK_SOURCE + INPUTS 缓存策略,
    与过程有关的使用 DEFAULT (TASK_SOURCE + INPUTS + RUN_ID) 缓存策略.
"""

import asyncio as aio
from enum import Enum
from fnmatch import fnmatch
from io import StringIO
from itertools import product
from typing import (
    Any,
    Awaitable,
    Callable,
    ClassVar,
    Concatenate,
    Iterator,
    ParamSpec,
    Self,
    TypeVar,
    overload,
)
from weakref import WeakValueDictionary

import pandas as pd
import prefect
from prefect.artifacts import (
    acreate_markdown_artifact,
    acreate_table_artifact,
    create_table_artifact,
)
from prefect.runtime import task_run
from prefect.types.entrypoint import EntrypointType
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    GetCoreSchemaHandler,
    model_serializer,
    model_validator,
)
from pydantic_core import CoreSchema, core_schema

from . import ROOT, Path
from . import arunps as _arunps
from . import module_logger
from . import runps as _runps
from . import timetag

LOGGER = module_logger(__spec__, __file__)
_M = TypeVar("_M", bound=BaseModel)
_P = ParamSpec("_P")
_R = TypeVar("_R")


# ==================================================================================== #


class SpacePoint(BaseModel):
    """实验空间点基类

    实验结果通常是一个多维稀疏矩阵, 这个类用于表达矩阵中元素的坐标,
    并提供由点采样张到整个空间采样的扫描器方法.
    """

    __dims__: ClassVar[tuple[str, ...]]

    @classmethod
    def __pydantic_init_subclass__(cls, **kwargs) -> None:
        super().__pydantic_init_subclass__(**kwargs)
        cls.__dims__ = tuple(sorted(cls.model_fields.keys()))

    def midx(self) -> tuple:
        """转换成一个 MultiIndex 元组"""

        return tuple(self.__dict__[dim] for dim in self.__dims__)

    @classmethod
    def sample(
        cls,
        task: Callable[Concatenate[Self, _P], _R],
        p: "SpacePoint",
        /,
        *args: _P.args,
        **kwargs: _P.kwargs,
    ) -> _R:
        """清洗点 p 到本类的维度后调用 task

        :param task: 以待清洗点为第一个参数的调用对象 (通常是子实验的任务)
        :param p: 待清洗的点, 可以是本类维度的超集
        :return: task 的返回值
        """

        return task(cls(**{d: getattr(p, d) for d in cls.__dims__}), *args, **kwargs)

    @classmethod
    def iter(cls, dims: dict[str, list], space: dict[str, list]) -> Iterator[Self]:
        """遍历实验空间

        :param dims: 维度名称 -> 取值范围, 未列出的视为动态维度
        :param space: 每个维度的取值范围, 字符串支持通配符, 未列出的视为全选
        """

        axes = list[list]()
        for dim in cls.__dims__:
            universe = dims.get(dim, ...)  # 候选全集, 默认为动态维度
            select = space.get(dim, ...)  # 未列出的维度视为全选

            if universe is ...:
                if select is ...:
                    raise ValueError("cannot dynamically select all", dim)
                axes.append(sorted(select))  # 动态维度只能显式列出取值
                continue
            if select is ...:
                axes.append(sorted(universe))  # 全选
                continue

            values = list()
            for idx in universe:
                if isinstance(idx, str):
                    for i in select:
                        # 允许字符串通配符匹配
                        if isinstance(i, str) and fnmatch(idx, i):
                            break
                    else:
                        continue
                elif idx not in select:
                    continue
                values.append(idx)
            values.sort()
            axes.append(values)

        for combo in product(*axes):
            yield cls(**dict(zip(cls.__dims__, combo)))

    @overload
    @classmethod
    async def sweep(
        cls,
        dims: dict[str, list],
        space: dict[str, list],
        Metrics: type[_M],
        sample: Callable[[Self], Awaitable[_M | None]],
    ) -> pd.DataFrame:
        """扫描实验空间 (遍历并采样实验点)

        :param dims: 维度名称 -> 取值范围, 未列出的视为动态维度
        :param space: 每个维度的取值范围, 字符串支持通配符, 未列出的视为全选
        :param Metrics: 评估指标数据模型
        :param sample: 采样函数, 如果实验点无效, 返回 None
        :return: 多维行索引 (MultiIndex) 对应实验点坐标 (无效项省略),
                 扁平的列索引对应 Metrics 的成员项.
        """

    @overload
    @classmethod
    async def sweep(
        cls,
        dims: dict[str, list],
        space: dict[str, list],
        Metrics: dict[str, type[_M]],
        sample: Callable[[Self], Awaitable[dict[str, _M] | None]],
    ) -> pd.DataFrame:
        """扫描实验空间 (遍历并采样实验点)

        :param dims: 维度名称 -> 取值范围, 未列出的视为动态维度
        :param space: 每个维度的取值范围, 字符串支持通配符, 未列出的视为全选
        :param Metrics: 多组评估指标数据模型
        :param sample: 采样函数, 如果实验点无效, 返回 None
        :return: 多维行索引 (MultiIndex) 对应实验点坐标 (无效项省略),
                 二维列索引分别对应每组的 Metrics 成员项.
        """

    @classmethod
    async def sweep(
        cls,
        dims: dict[str, list],
        space: dict[str, list],
        Metrics: type[_M] | dict[str, type[_M]],
        sample: Callable[[Self], Awaitable[_M | dict[str, _M] | None]],
    ) -> pd.DataFrame:

        columns: list | pd.MultiIndex
        if isinstance(Metrics, type):
            columns = list(Metrics.model_fields.keys())

            async def sample_and_check(point: Self) -> tuple[tuple, list] | None:
                row: list
                try:
                    metrics = await sample(point)
                    if metrics is None:
                        return None
                    if not isinstance(metrics, Metrics):
                        raise TypeError(metrics, Metrics)
                except Exception as e:
                    tags = {"midx": point.midx(), "type": type(e).__name__}
                    LOGGER.exception("采样失败", extra={"tags": tags})
                    row = [None] * len(columns)
                    row.append(f"{type(e).__name__}: {e}")
                else:
                    row = [*(metrics.__dict__[i] for i in columns), "✅"]
                return point.midx(), row

            async with aio.TaskGroup() as tg:
                tasks = [
                    tg.create_task(sample_and_check(point))
                    for point in cls.iter(dims, space)
                ]
            columns.append("!?")  # 追加一出错列

        elif isinstance(Metrics, dict):
            columns = [
                (group, field)
                for group, model in Metrics.items()
                for field in model.model_fields
            ]

            async def sample_and_check(point: Self) -> tuple[tuple, list] | None:
                try:
                    grouped = await sample(point)
                    if grouped is None:
                        return None
                    if not isinstance(grouped, dict):
                        raise TypeError(grouped)
                    for group, model in Metrics.items():
                        if not isinstance(grouped.get(group), model):
                            raise TypeError(grouped.get(group), model)
                except Exception as e:
                    tags = {"midx": point.midx(), "type": type(e).__name__}
                    LOGGER.exception("采样失败", extra={"tags": tags})
                    row = [*(None for _ in columns), f"{type(e).__name__}: {e}"]
                else:
                    row = [
                        *(grouped[group].__dict__[field] for group, field in columns),
                        "✅",
                    ]
                return point.midx(), row

            async with aio.TaskGroup() as tg:
                tasks = [
                    tg.create_task(sample_and_check(point))
                    for point in cls.iter(dims, space)
                ]
            columns.append(("!?", ""))  # 追加一出错列
            columns = pd.MultiIndex.from_tuples(columns, names=("Metrics", "Field"))
        else:
            raise TypeError(Metrics, (type, dict))

        results = [r for t in tasks if (r := t.result()) is not None]
        return pd.DataFrame(
            [row for _, row in results],
            columns=columns,
            index=pd.MultiIndex.from_tuples(
                [midx for midx, _ in results], names=cls.__dims__
            ),
        ).convert_dtypes()  # DataFrame 是"按列统一 dtype"


async def save_result(df: pd.DataFrame, dir: Path) -> Path:
    """保存实验结果的 DataFrame 到指定目录, 同时报告给 Prefect"""
    dir.mkdir(parents=True, exist_ok=True)
    json_path = dir / f"{timetag(us=False)}.{task_run.get_id()}.json"
    df.to_json(json_path)
    sio = StringIO()
    df.to_markdown(sio)
    await acreate_markdown_artifact(sio.getvalue(), description=str(json_path))
    return json_path


# ==================================================================================== #
# 文件锁修正 - 干掉 Prefect FileSystemLockManager 的并发竞态


import os
from datetime import timedelta
from uuid import uuid4

import anyio
import pydantic_core
from prefect.locking.filesystem import FileSystemLockManager as _PrefectLockManager
from prefect.types._datetime import now as _now


class FileSystemLockManager(_PrefectLockManager):
    """文件锁管理器 (修正 Prefect 的并发 BUG)

    Prefect 自带的 FileSystemLockManager 一并发就翻车, 而且翻得相当低级:

    * 建锁时先 touch 出一个空锁文件, 过一会儿才把持有者信息写进去
      (filesystem.py:161-185), 也就是"建锁"和"写锁"不是原子的, 别人正好能在这个
      空窗期读到空文件;
    * 读锁文件时只捕获 FileNotFoundError (filesystem.py:62-73), 读到空文件就让
      pydantic_core.from_json 抛 ValueError, 于是整个任务直接崩掉, 而不是老实等锁;
    * 异步 aacquire_lock 撞锁时竟然回退去调同步的 acquire_lock (filesystem.py:168),
      在异步任务里同步阻塞事件循环.

    就这还撑得起 isolation_level=SERIALIZABLE? 于是"同一点并发重复提交、靠缓存去重"
    这种再普通不过的场景, 一并发就炸. 真是绝了.

    修正:
    * 读锁文件解析失败 (空/半成品) 时, 视为"已被未知持有者锁定", 让调用方正常等锁;
    * 异步获取锁全程 await, 并用"写临时文件 + 硬链接"保证锁文件一旦可见就内容完整,
      既消灭空窗期, 那次同步兜底也就用不上了.
    """

    def _get_lock_info(self, key, use_cache=True):
        try:
            return super()._get_lock_info(key, use_cache)
        except ValueError:
            # 读到空/半成品锁文件: 视为已被锁定, 持有者未知
            return {
                "holder": "",
                "expiration": None,
                "path": self._lock_path_for_key(key),
            }

    async def _aget_lock_info(self, key, use_cache=True):
        try:
            return await super()._aget_lock_info(key, use_cache)
        except ValueError:
            return {
                "holder": "",
                "expiration": None,
                "path": self._lock_path_for_key(key),
            }

    async def aacquire_lock(self, key, holder, acquire_timeout=None, hold_timeout=None):
        await anyio.Path(self.lock_files_directory).mkdir(parents=True, exist_ok=True)
        lock_path = self._lock_path_for_key(key)

        if self.is_locked(key) and not self.is_lock_holder(key, holder):
            if not await self.await_for_lock(key, acquire_timeout):
                return False

        expiration = (
            _now("UTC") + timedelta(seconds=hold_timeout)
            if hold_timeout is not None
            else None
        )
        content = pydantic_core.to_json(
            {
                "holder": holder,
                "expiration": str(expiration) if expiration is not None else None,
            }
        )

        while True:
            # 先写临时文件, 再硬链接到锁文件; link 只在目标不存在时成功且是原子的,
            # 因此锁文件要么不存在, 要么内容完整
            tmp_path = lock_path.with_name(lock_path.name + "." + uuid4().hex + ".tmp")
            tmp_path.write_bytes(content)
            try:
                os.link(tmp_path, lock_path)
                break
            except FileExistsError:
                if self.is_lock_holder(key, holder):  # 自己重入
                    break
                if not await self.await_for_lock(key, acquire_timeout):
                    return False
            finally:
                tmp_path.unlink(missing_ok=True)

        self._locks[key] = {
            "holder": holder,
            "expiration": expiration,
            "path": lock_path,
        }
        return True


# ==================================================================================== #
# 序列化支持 - 为了使工作流可以被可重试, 所有 tool 边界上的类型 (参数和返回值)
# 原理上都必须可被序列化, 进而可被缓存!


class EnumModel(Enum):
    """基于名称的可序列化枚举模型

    这个类的作用在于允许将不可序列化的对象与枚举成员关联,
    从而将它们以枚举名的形式序列化或反序列化.
    """

    @classmethod
    def __get_pydantic_core_schema__(
        cls, _source_type: Any, _handler: GetCoreSchemaHandler
    ) -> CoreSchema:
        def validate(value: Any) -> "EnumModel":
            if isinstance(value, cls):
                return value
            if isinstance(value, str):
                return cls[value]  # 按成员名反序列化
            raise ValueError(value)  # TODO 更好的错误信息?

        return core_schema.no_info_plain_validator_function(
            validate,
            serialization=core_schema.plain_serializer_function_ser_schema(
                lambda x: x.name  # 序列化为成员名
            ),
        )


class NamedModels(BaseModel):
    """命名模型基类

    所有子类对象都被归约到统一的命名空间中按名称序列化,
    在反序列化时多态地从命名空间中取回同一对象.
    """

    model_config = ConfigDict(arbitrary_types_allowed=True)

    name: str = Field(frozen=True)
    """用于序列化的对象名, 唯一标识本类的对象"""

    @property
    def __name__(self):
        return type(self).__qualname__ + "@" + self.name

    def __new__(cls, *, name: str, **kwargs) -> Self:
        obj = BaseModel.__new__(cls)
        name = cls.__qualname__ + "@" + name
        exists = NAMED_MODELS.setdefault(name, obj)
        if exists is not obj:
            raise ValueError("name conflict", name, exists, obj)
        return obj

    @model_serializer(mode="plain")
    def __serialize(self) -> str:
        return type(self).__qualname__ + "@" + self.name

    @model_validator(mode="wrap")
    @classmethod
    def __validate(cls, value: Any, handler):
        if isinstance(value, str):
            exists = NAMED_MODELS.get(value)
            if exists is None:
                raise ValueError("not exists", value)
            return exists
        return handler(value)


NAMED_MODELS = WeakValueDictionary[str, Any]()
"""所有的命名对象"""


# ==================================================================================== #


class Deployment(BaseModel):
    """一个 flow 的通用 Prefect deployment 配置."""

    name: str

    work_pool_name: str

    parameters: dict[str, Any] = Field(default_factory=dict)

    job_variables: dict[str, Any] = Field(
        default_factory=lambda: {"working_dir": "."}
    )


class Flows:

    def __init__(
        self,
        module_qualname: str,
        flow_name_prefix: str,
    ) -> None:
        self.__module_qualname = module_qualname
        self.__flow_name_prefix = flow_name_prefix
        self.__all = list[prefect.Flow]()

    def wrap(self, f: Callable[_P, _R]) -> prefect.Flow[_P, _R]:
        ret = prefect.flow(  # type: ignore
            f,
            name=self.__flow_name_prefix + "." + f.__name__,
            log_prints=True,
        )
        self.__all.append(ret)
        return ret

    @staticmethod
    def select_deployment(
        deployments: list[Deployment], name: str
    ) -> Deployment:
        names = [deployment.name for deployment in deployments]
        duplicates = sorted({item for item in names if names.count(item) > 1})
        if duplicates:
            raise ValueError(f"duplicate deployment: {duplicates[0]}")
        for deployment in deployments:
            if deployment.name == name:
                return deployment
        available = ", ".join(sorted(names))
        raise ValueError(
            f"unknown deployment: {name}; available deployments: {available}"
        )

    @staticmethod
    def call_parameters(
        flow: prefect.Flow,
        deployment: Deployment,
        args: tuple,
        kwargs: dict,
    ) -> dict[str, Any]:
        from prefect.utilities.callables import get_call_parameters

        return get_call_parameters(
            flow.fn,
            args,
            {**deployment.parameters, **kwargs},
        )

    async def deploy(
        self,
        flow: prefect.Flow,
        deployment: Deployment,
    ) -> None:
        await flow.deploy(  # type: ignore[misc]
            name=deployment.name,
            work_pool_name=deployment.work_pool_name,
            parameters=deployment.parameters,
            job_variables=deployment.job_variables,
            entrypoint_type=EntrypointType.MODULE_PATH,
            ignore_warnings=True,
        )

    async def deploy_all(
        self,
        deployments: dict[str, list[Deployment]],
    ) -> None:
        """按照配置为所有已注册 flow 创建 deployments."""

        for flow in self.__all:
            name = flow.fn.__name__
            configured = deployments.get(name)
            if configured is None:
                raise ValueError(f"missing deployments: {name}")
            for deployment in configured:
                # 在部署前统一校验同一 flow 下 deployment 名称的唯一性。
                self.select_deployment(configured, deployment.name)
                await self.deploy(flow, deployment)


def run_task(task: Callable[_P, _R], self, *args: _P.args, **kwargs: _P.kwargs) -> _R:
    """剥开一个 task, 直接执行它的 .fn (使 UI 上更好看一些)

    之所以用这个函数, 是因为 Prefect 的 typing 有问题, 打个该死的补丁"""
    return task.fn(self, *args, **kwargs)  # type: ignore


def run_flow(
    flows: Flows,
    flow: prefect.Flow[_P, _R],
    deployments: list[Deployment],
    *args: _P.args,
    **kwargs: _P.kwargs,
) -> None:
    from asyncio import Runner
    from typing import Annotated

    from prefect.deployments import arun_deployment
    from rich import print
    from typer import Option, run

    def cli(
        deployment_name: str,
        debug: Annotated[bool, Option()] = False,
    ) -> None:
        deployment = flows.select_deployment(deployments, deployment_name)
        params = flows.call_parameters(flow, deployment, args, kwargs)
        with Runner() as runner:
            if debug:
                # 调试模式下直接运行
                runner.run(flow(**params))  # type: ignore
                return
            # 默认情况下交给 Worker 运行以便支持重试
            runner.run(flows.deploy(flow, deployment))
            flow_run = runner.run(
                arun_deployment(
                    f"{flow.name}/{deployment.name}",
                    parameters=params,  # type: ignore
                    timeout=0,
                )
            )
            print(
                f"[red]==>[/] [yellow]{flow_run.name}[/]"
                f" [green]{flow_run.flow_id}[/]"
            )

    run(cli)


def _wrap_runps(f: Callable[_P, _R]) -> prefect.Task[_P, _R]:

    def runps(*args, **kwargs):
        out, err, time, exit = f(*args, **kwargs)
        create_table_artifact(
            {
                "key": ["stdout", "stderr", "time", "exit"],
                "value": [str(out), str(err), str(time), exit],
            }
        )
        return out, err, time, exit

    return prefect.task(runps)  # type: ignore


runps = _wrap_runps(_runps)


def _wrap_arunps(f: Callable[_P, _R]) -> prefect.Task[_P, _R]:

    async def arunps(*args, **kwargs):
        out, err, time, exit = await f(*args, **kwargs)
        await acreate_table_artifact(
            {
                "key": ["stdout", "stderr", "time", "exit"],
                "value": [str(out), str(err), str(time), exit],
            }
        )
        return out, err, time, exit

    return prefect.task(arunps)  # type: ignore


arunps = _wrap_arunps(_arunps)
