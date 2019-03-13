libco源码导读

# eventloop

目录:co_routine.cpp

eventloop负责:

- 监听epoll的fd,使用`co_epoll_wait`进行查看那些fd可以使用,能使用的fd进行处理
- 处理当前的超时队列哪些可以处理的

```cpp
void co_eventloop( stCoEpoll_t *ctx,pfn_co_eventloop_t pfn,void *arg )
{
	if( !ctx->result )
	{
		ctx->result =  co_epoll_res_alloc( stCoEpoll_t::_EPOLL_SIZE );
	}
	co_epoll_res *result = ctx->result;


	for(;;)
	{
		//返回多少个fd可以处理
		int ret = co_epoll_wait( ctx->iEpollFd,result,stCoEpoll_t::_EPOLL_SIZE, 1 );

		stTimeoutItemLink_t *active = (ctx->pstActiveList);
		stTimeoutItemLink_t *timeout = (ctx->pstTimeoutList);

		memset( timeout,0,sizeof(stTimeoutItemLink_t) );
		//当前能处理的fd放在协程的ctx pstActiveList尾部
		// 有需要处理的事情prepare处理.否则add tail
		for(int i=0;i<ret;i++)
		{
			stTimeoutItem_t *item = (stTimeoutItem_t*)result->events[i].data.ptr;
			if( item->pfnPrepare )
			{
				item->pfnPrepare( item,result->events[i],active );
			}
			else
			{
				AddTail( active,item );
			}
		}


		unsigned long long now = GetTickMS();
		TakeAllTimeout( ctx->pTimeout,now,timeout );

		stTimeoutItem_t *lp = timeout->head;
		while( lp )
		{
			//printf("raise timeout %p\n",lp);
			lp->bTimeout = true;
			lp = lp->pNext;
		}
		//所有待处理的事情
		Join<stTimeoutItem_t,stTimeoutItemLink_t>( active,timeout );

		lp = active->head;
		while( lp )
		{
			//待处理事件每个进行处理
			PopHead<stTimeoutItem_t,stTimeoutItemLink_t>( active );
            if (lp->bTimeout && now < lp->ullExpireTime) 
			{
				int ret = AddTimeout(ctx->pTimeout, lp, now);
				if (!ret) 
				{
					lp->bTimeout = false;
					lp = active->head;
					continue;
				}
			}
			if( lp->pfnProcess )
			{
				lp->pfnProcess( lp );
			}

			lp = active->head;
		}
		if( pfn )
		{
			if( -1 == pfn( arg ) )
			{
				break;
			}
		}

	}
}
```

# co_create

根据入参构造当前协程

主要依靠`co_create_env`用**当前线程**的`env`构造协程

```cpp
//创建协程 入参: 协程 属性 协程函数 入参
int co_create( stCoRoutine_t **ppco,const stCoRoutineAttr_t *attr,pfn_co_routine_t pfn,void *arg )
{
	if( !co_get_curr_thread_env() ) 
	{
		co_init_curr_thread_env();
	}
	//取出当前线程的协程环境
	stCoRoutine_t *co = co_create_env( co_get_curr_thread_env(), attr, pfn,arg );
	//给返回的ppco内容中,这里仅仅把指针返回即可
	*ppco = co;
	return 0;
}
```

# co_create_env

根据`env`进行协程构造,返回`co`结构

流程:

- attr对齐
- 分配`stack_mem`,并初始化(`stack_men`获得地址,bp位置是`stack_men`+`buffer`大小)
- ctx.ss_sp是`stack_mem->stack_buffer`的地址

```cpp
//根据入参env,attr,pfn, arg创建协程,返回coroutine
struct stCoRoutine_t *co_create_env( stCoRoutineEnv_t * env, const stCoRoutineAttr_t* attr,
		pfn_co_routine_t pfn,void *arg )
{

	//协程属性
	stCoRoutineAttr_t at;
	if( attr )
	{
		memcpy( &at,attr,sizeof(at) );
	}
	if( at.stack_size <= 0 )
	{
		at.stack_size = 128 * 1024;
	}
	else if( at.stack_size > 1024 * 1024 * 8 )
	{
		at.stack_size = 1024 * 1024 * 8;
	}

	//字节对齐
	//如果& 0xFFF >0  就是低位有0的时候
	//&= ~0xFFF  就是低位清空
	//+= 0x1000 清空位补齐
	//确保是xxx000
	if( at.stack_size & 0xFFF ) 
	{
		at.stack_size &= ~0xFFF;
		at.stack_size += 0x1000;
	}

	//本地协程pointer
	stCoRoutine_t *lp = (stCoRoutine_t*)malloc( sizeof(stCoRoutine_t) );
	
	memset( lp,0,(long)(sizeof(stCoRoutine_t))); 


	lp->env = env;
	lp->pfn = pfn;
	lp->arg = arg;

	//本地协程栈属性 在堆中分配
	stStackMem_t* stack_mem = NULL;
	//如果有全局共享栈,使用共享栈.否则新建 
	if( at.share_stack )
	{
		stack_mem = co_get_stackmem( at.share_stack);
		at.stack_size = at.share_stack->stack_size;
	}
	else
	{
		//默认栈大小:128*1024  堆上分配
		stack_mem = co_alloc_stackmem(at.stack_size);
	}
	//local pointer初始化
	lp->stack_mem = stack_mem;
	//堆中协程栈的开始指针
	lp->ctx.ss_sp = stack_mem->stack_buffer;
	//堆中协程栈的大小
	lp->ctx.ss_size = at.stack_size;

	lp->cStart = 0;
	lp->cEnd = 0;
	lp->cIsMain = 0;
	lp->cEnableSysHook = 0;
	lp->cIsShareStack = at.share_stack != NULL;

	lp->save_size = 0;
	lp->save_buffer = NULL;

	return lp;
}
```

# co_resume

切入协程

流程

- 拿出当前`env`的pCallStack顶栈
- 如果当前协程`start`标记未设定,使用`coctx_make`设置当前协程上下文
- 当前协程栈顶加入当前的`co`
- 原来协程切出,`co`协程切入

```cpp
//切入协程co
void co_resume( stCoRoutine_t *co )
{
	stCoRoutineEnv_t *env = co->env;
	//线程当前处理的
	stCoRoutine_t *lpCurrRoutine = env->pCallStack[ env->iCallStackSize - 1 ];
	//如果是初始化,cstart==0,此时cstart=1
	if( !co->cStart )
	{
		coctx_make( &co->ctx,(coctx_pfn_t)CoRoutineFunc,co,0 );
		co->cStart = 1;
	}
	//把当前要处理的co先入栈
	env->pCallStack[ env->iCallStackSize++ ] = co;
	//当前处理的协程先入栈 让co先恢复
	co_swap( lpCurrRoutine, co );


}
```

# coctx_make

创建当前协程的上下文

注意点

- sp取的是`stack_mem`的`stack_buffer`地址
- 上下文中kRETAddr写入了回调函数`pfn`的地址

```cpp
//创建上下文 s传入协程co 
int coctx_make( coctx_t *ctx,coctx_pfn_t pfn,const void *s,const void *s1 )
{
	//sp指针:zp+栈大小
	char *sp = ctx->ss_sp + ctx->ss_size;
	sp = (char*) ((unsigned long)sp & -16LL  );
	//ctx->regs清空
	memset(ctx->regs, 0, sizeof(ctx->regs));

	//regs[13]:rsp
	ctx->regs[ kRSP ] = sp - 8;

	//regs[9]:ret;
	ctx->regs[ kRETAddr] = (char*)pfn;
	//reg[7]: rdi 函数第二个参数
	ctx->regs[ kRDI ] = (char*)s;
	//reg[8]: rsi 函数参数
	ctx->regs[ kRSI ] = (char*)s1;
	return 0;
}
```

# co_swap

上下文交换

注意点

- 当前协程`co`地址是进入当前`co_swap`的栈地址,因为后续切回去的时候要找回当前栈
- 对`env`的pending_co occupy_co进行调整
- `coctx_swap`交换上下文,交换后`curr`切出,`pending_co`切入

```cpp
//交换协程.curr保存,pending_co继续
void co_swap(stCoRoutine_t* curr, stCoRoutine_t* pending_co)
{
	//获取线程当前环境
 	stCoRoutineEnv_t* env = co_get_curr_thread_env();

	//get curr stack sp
	char c;
	//当前栈指针是新开辟c的指针
	curr->stack_sp= &c;

	//如果将要做的协程栈不是共享,即将的co和occupy co都置空
	if (!pending_co->cIsShareStack)
	{
		env->pending_co = NULL;
		env->occupy_co = NULL;
	}
	//如果协程栈是共享的
	else 
	{
		//环境中即将进行的co是入参pending_co
		env->pending_co = pending_co;
		//get last occupy co on the same stack mem
		//把将要处理的协程放入occupy_co中
		stCoRoutine_t* occupy_co = pending_co->stack_mem->occupy_co;
		//set pending co to occupy thest stack mem;
		//pending_co的栈中的occupy_co设置为自己  应该说指向自己
		pending_co->stack_mem->occupy_co = pending_co;

		//当前环境的occupy_co设置为入参pending的
		env->occupy_co = occupy_co;
		//如果当前协程存在且当前协程不等于即将处理的
		if (occupy_co && occupy_co != pending_co)
		{
			//保存栈中内存信息
			save_stack_buffer(occupy_co);
		}
	}

	//swap context
	//进程上下文切换,协程切换
	coctx_swap(&(curr->ctx),&(pending_co->ctx) );

	//能执行到这里,证明已经切换回来.
	//stack buffer may be overwrite, so get again;
	stCoRoutineEnv_t* curr_env = co_get_curr_thread_env();
	stCoRoutine_t* update_occupy_co =  curr_env->occupy_co;
	stCoRoutine_t* update_pending_co = curr_env->pending_co;
	
	if (update_occupy_co && update_pending_co && update_occupy_co != update_pending_co)
	{
		//resume stack buffer
		if (update_pending_co->save_buffer && update_pending_co->save_size > 0)
		{
			memcpy(update_pending_co->stack_sp, update_pending_co->save_buffer, update_pending_co->save_size);
		}
	}
}

```

# coctx_swap

汇编,切出切入协程

把`curr`环境上下文放入reg[]中.

- leaq 112(%rdi),%rsp 因为14*8=112 当前rsp指向reg[14]这个数组
- 依次push:把当前各个寄存器(包括rsp,rbp和栈相关的以及其他运算结果的寄存器数据)压入curr->reg[14]中.

然后把`pending`的放入当前的各个寄存器中

- movq %rsi, %rsp 把当前基地址设置为rsi,就是第二个参数(pending->ctx)
- 依次pop:把pending->reg[14]的内容依次拿出来放到当前各个寄存器中.注意:pop的时候地址是增加的,不是减少.因此把reg[0] reg[1] … reg[14]的内容都拿出来放到了寄存器中
- **最后popq %rsp,rsp更改,此时已经进入了pending的协程空间**.
- pushq %rax 把函数的返回点压入新的栈



```S
/*
* Tencent is pleased to support the open source community by making Libco available.

* Copyright (C) 2014 THL A29 Limited, a Tencent company. All rights reserved.
*
* Licensed under the Apache License, Version 2.0 (the "License"); 
* you may not use this file except in compliance with the License. 
* You may obtain a copy of the License at
*
*	http://www.apache.org/licenses/LICENSE-2.0
*
* Unless required by applicable law or agreed to in writing, 
* software distributed under the License is distributed on an "AS IS" BASIS, 
* WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. 
* See the License for the specific language governing permissions and 
* limitations under the License.
*/

.globl coctx_swap
#if !defined( __APPLE__ ) && !defined( __FreeBSD__ )
.type  coctx_swap, @function
#endif
coctx_swap:

#if defined(__i386__)
	leal 4(%esp), %eax //sp 
	movl 4(%esp), %esp 
	leal 32(%esp), %esp //parm a : &regs[7] + sizeof(void*)

	pushl %eax //esp ->parm a 

	pushl %ebp
	pushl %esi
	pushl %edi
	pushl %edx
	pushl %ecx
	pushl %ebx
	pushl -4(%eax)

	
	movl 4(%eax), %esp //parm b -> &regs[0]

	popl %eax  //ret func addr
	popl %ebx  
	popl %ecx
	popl %edx
	popl %edi
	popl %esi
	popl %ebp
	popl %esp
	pushl %eax //set ret func addr

	xorl %eax, %eax
	ret

#elif defined(__x86_64__)
	leaq 8(%rsp),%rax
	leaq 112(%rdi),%rsp
	pushq %rax
	pushq %rbx
	pushq %rcx
	pushq %rdx

	pushq -8(%rax) //ret func addr

	pushq %rsi
	pushq %rdi
	pushq %rbp
	pushq %r8
	pushq %r9
	pushq %r12
	pushq %r13
	pushq %r14
	pushq %r15
	
	movq %rsi, %rsp
	popq %r15
	popq %r14
	popq %r13
	popq %r12
	popq %r9
	popq %r8
	popq %rbp
	popq %rdi
	popq %rsi
	popq %rax //ret func addr
	popq %rdx
	popq %rcx
	popq %rbx
	popq %rsp
	pushq %rax
	
	xorl %eax, %eax
	ret
#endif

```

# co_poll

轮训fd 并切出

```cpp
int	co_poll( stCoEpoll_t *ctx,struct pollfd fds[], nfds_t nfds, int timeout_ms )
{
	return co_poll_inner(ctx, fds, nfds, timeout_ms, NULL);
}
```

# co_poll_inner

```cpp
// 处理poll事件,添加到poll事件中,并切出协程
//ctx:epoll结构体
//fds poll的fd数组
//nfds 多少个fd
//timeout 超时
//poolfunc poll处理函数
int co_poll_inner( stCoEpoll_t *ctx,struct pollfd fds[], nfds_t nfds, int timeout, poll_pfn_t pollfunc)
{
    if (timeout == 0)
	{
		return pollfunc(fds, nfds, timeout);
	}
	if (timeout < 0)
	{
		timeout = INT_MAX;
	}
	int epfd = ctx->iEpollFd;
	stCoRoutine_t* self = co_self();

	//1.struct change
	//当前处理的poll事件
	stPoll_t& arg = *((stPoll_t*)malloc(sizeof(stPoll_t)));
	memset( &arg,0,sizeof(arg) );

	arg.iEpollFd = epfd;
	arg.fds = (pollfd*)calloc(nfds, sizeof(pollfd));
	arg.nfds = nfds;

	stPollItem_t arr[2];
	if( nfds < sizeof(arr) / sizeof(arr[0]) && !self->cIsShareStack)
	{
		arg.pPollItems = arr;
	}	
	else
	{
		arg.pPollItems = (stPollItem_t*)malloc( nfds * sizeof( stPollItem_t ) );
	}
	memset( arg.pPollItems,0,nfds * sizeof(stPollItem_t) );

	arg.pfnProcess = OnPollProcessEvent;
	arg.pArg = GetCurrCo( co_get_curr_thread_env() );
	
	
	//2. add epoll
	//把epoll事件添加到arg中
	for(nfds_t i=0;i<nfds;i++)
	{
		arg.pPollItems[i].pSelf = arg.fds + i;
		arg.pPollItems[i].pPoll = &arg;

		arg.pPollItems[i].pfnPrepare = OnPollPreparePfn;
		struct epoll_event &ev = arg.pPollItems[i].stEvent;

		if( fds[i].fd > -1 )
		{
			ev.data.ptr = arg.pPollItems + i;
			ev.events = PollEvent2Epoll( fds[i].events );

			// 把事件添加到环境中
			int ret = co_epoll_ctl( epfd,EPOLL_CTL_ADD, fds[i].fd, &ev );
			if (ret < 0 && errno == EPERM && nfds == 1 && pollfunc != NULL)
			{
				if( arg.pPollItems != arr )
				{
					free( arg.pPollItems );
					arg.pPollItems = NULL;
				}
				free(arg.fds);
				free(&arg);
				return pollfunc(fds, nfds, timeout);
			}
		}
		//if fail,the timeout would work
	}

	//3.add timeout

	unsigned long long now = GetTickMS();
	arg.ullExpireTime = now + timeout;
	int ret = AddTimeout( ctx->pTimeout,&arg,now );
	int iRaiseCnt = 0;
	if( ret != 0 )
	{
		co_log_err("CO_ERR: AddTimeout ret %d now %lld timeout %d arg.ullExpireTime %lld",
				ret,now,timeout,arg.ullExpireTime);
		errno = EINVAL;
		iRaiseCnt = -1;

	}
    else
	{
		co_yield_env( co_get_curr_thread_env() );
		iRaiseCnt = arg.iRaiseCnt;
	}

    {
		//clear epoll status and memory
		RemoveFromLink<stTimeoutItem_t,stTimeoutItemLink_t>( &arg );
		for(nfds_t i = 0;i < nfds;i++)
		{
			int fd = fds[i].fd;
			if( fd > -1 )
			{
				co_epoll_ctl( epfd,EPOLL_CTL_DEL,fd,&arg.pPollItems[i].stEvent );
			}
			fds[i].revents = arg.fds[i].revents;
		}


		if( arg.pPollItems != arr )
		{
			free( arg.pPollItems );
			arg.pPollItems = NULL;
		}

		free(arg.fds);
		free(&arg);
	}

	return iRaiseCnt;
}
```

# co_yield_env

切出当前协程

```cpp
//恢复到上一个协程.yield,退让
void co_yield_env( stCoRoutineEnv_t *env )
{
	
	stCoRoutine_t *last = env->pCallStack[ env->iCallStackSize - 2 ];
	stCoRoutine_t *curr = env->pCallStack[ env->iCallStackSize - 1 ];

	env->iCallStackSize--;

	co_swap( curr, last);
}
```

