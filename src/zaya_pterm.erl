
-module(zaya_pterm).

%%=================================================================
%%	SERVICE API
%%=================================================================
-export([
  create/1,
  open/1,
  close/1,
  remove/1
]).

%%=================================================================
%%	LOW_LEVEL API
%%=================================================================
-export([
  read/2,
  write/2,
  delete/2
]).

%%=================================================================
%%	ITERATOR API
%%=================================================================
-export([
  first/1,
  last/1,
  next/2,
  prev/2
]).

%%=================================================================
%%	HIGH-LEVEL API
%%=================================================================
-export([
  find/2,
  foldl/4,
  foldr/4
]).

%%=================================================================
%%	COPY API
%%=================================================================
-export([
  copy/3,
  dump_batch/2
]).

%%=================================================================
%%	TRANSACTION API
%%=================================================================
-export([
  commit/3,
  prepare_rollback/3,
  is_persistent/0
]).

%%=================================================================
%%	POOL API
%%=================================================================
-export([
  pool_batch/2
]).

%%=================================================================
%%	INFO API
%%=================================================================
-export([
  get_size/1
]).

-record(ref,{ pterm, locks, pool }).
-record(data,{ dict, index }).
-define(ref(Ref),{?MODULE, Ref}).
-define(none, {?MODULE, undefined}).
-define(locks(Ref), binary_to_atom( unicode:characters_to_binary(io_lib:format("~p",[Ref])), utf8) ).
-define(BYPASS_BATCH_SIZE, 100).

%%=================================================================
%%	SERVICE
%%=================================================================
create( Params )->
  open( Params ).

open( Params )->
  PTerm = ?ref(erlang:make_ref()),
  {ok, LocksPid} = elock:start_link( ?locks(PTerm) ),
  Ref = #ref{ pterm = PTerm, locks = LocksPid, pool = undefined },
  try
    persistent_term:put(PTerm, #data{
      dict = #{},
      index = gb_sets:new()
    }),
    open_pool(Ref, Params)
  catch
    Class:Reason:Stack->
      catch close(Ref),
      erlang:raise(Class, Reason, Stack)
  end.

close(#ref{ pterm = PTerm, locks = LocksPid, pool = Pool })->
  catch close_pool(Pool),
  catch unlink( LocksPid ),
  catch exit( LocksPid, shutdown ),
  catch persistent_term:erase( PTerm ),
  ok.

remove( _Params )->
  ok.

%%=================================================================
%%	LOW_LEVEL
%%=================================================================
read(#ref{ pterm = PTerm }, Keys )->
  #data{ dict = Dict } = persistent_term:get( PTerm ),
  do_read( Dict, Keys ).

do_read(Dict, [Key|Rest])->
  case maps:find(Key, Dict) of
    {ok,Value}->
      [{Key, Value} | do_read(Dict, Rest)];
    _->
      do_read(Dict, Rest)
  end;
do_read(_Dict,[])->
  [].

write(#ref{ pool = Pool } = Ref, KVs)
  when Pool =:= disabled; length(KVs) > ?BYPASS_BATCH_SIZE->
  locked_update(Ref, fun(Data)-> do_write(Data, KVs) end);
write(#ref{ pool = Pool }, KVs)->
  zaya_pool:call(Pool, [{write, KVs}]).

do_write( #data{ dict = Dict, index = Index } = Data, [{K,V} | Rest])->
  do_write(Data#data{ dict = Dict#{ K => V }, index = gb_sets:add_element(K, Index) }, Rest);
do_write(Data, [])->
  Data.


delete(#ref{ pool = Pool } = Ref, Keys)
  when Pool =:= disabled; length(Keys) > ?BYPASS_BATCH_SIZE->
  locked_update(Ref, fun(Data)-> do_delete(Data, Keys) end);
delete(#ref{ pool = Pool }, Keys)->
  zaya_pool:call(Pool, [{delete, Keys}]).

do_delete( #data{ dict = Dict, index = Index } = Data, [K | Rest])->
  do_delete(Data#data{ dict = maps:remove(K, Dict), index = gb_sets:del_element(K, Index) }, Rest);
do_delete(Data, [])->
  Data.

%%=================================================================
%%	ITERATOR
%%=================================================================
first( #ref{ pterm = PTerm } )->
  #data{ dict = Dict, index = Index } = persistent_term:get( PTerm ),
  try
    First = gb_sets:smallest( Index ),
    {First, maps:get(First, Dict)}
  catch
    _:_-> undefined
  end.

last( #ref{ pterm = PTerm } )->
  #data{ dict = Dict, index = Index } = persistent_term:get( PTerm ),
  try
    Last = gb_sets:largest( Index ),
    {Last, maps:get(Last, Dict)}
  catch
    _:_-> undefined
  end.

next( #ref{ pterm = PTerm }, Key )->
  #data{ dict = Dict, index = Index } = persistent_term:get( PTerm ),
  I = gb_sets:iterator_from(Key, Index, ordered),
  case gb_sets:next( I ) of
    {Key, I1} ->
      case gb_sets:next( I1 ) of
        {Next, _}-> {Next, maps:get(Next, Dict)};
        _-> undefined
      end;
    {Next,_}->
      {Next, maps:get(Next, Dict)};
    _->
      undefined
  end.

prev( #ref{ pterm = PTerm }, Key )->
  #data{ dict = Dict, index = Index } = persistent_term:get( PTerm ),
  I = gb_sets:iterator_from(Key, Index, reversed),
  case gb_sets:next( I ) of
    {Key, I1} ->
      case gb_sets:next( I1 ) of
        {Next, _}-> {Next, maps:get(Next, Dict)};
        _-> undefined
      end;
    {Next,_}->
      {Next, maps:get(Next, Dict)};
    _->
      undefined
  end.

%%=================================================================
%%	HIGH-LEVEL API
%%=================================================================
%----------------------FIND------------------------------------------
find(#ref{ pterm = PTerm }, Query)->
  #data{ dict = Dict, index = Index } = persistent_term:get( PTerm ),

  Itr =
    case Query of
      #{start := Start}-> gb_sets:iterator_from(Start, Index);
      _-> gb_sets:iterator( Index )
    end,

  case Query of
    #{ stop:=Stop, ms:= MS, limit:=Limit }->
      CompiledMS = ets:match_spec_compile(MS),
      iterate_query(gb_sets:next(Itr), Dict, Stop, CompiledMS, Limit );
    #{ stop:=Stop, ms:= MS}->
      CompiledMS = ets:match_spec_compile(MS),
      iterate_ms_stop(gb_sets:next(Itr), Dict, Stop, CompiledMS );
    #{ stop:= Stop, limit := Limit }->
      iterate_stop_limit(gb_sets:next(Itr), Dict, Stop, Limit );
    #{ stop:= Stop }->
      iterate_stop(gb_sets:next(Itr), Dict, Stop);
    #{ms:= MS, limit := Limit}->
      iterate_ms_limit(gb_sets:next(Itr), Dict, ets:match_spec_compile(MS), Limit );
    #{ms:= MS}->
      iterate_ms(gb_sets:next(Itr), Dict, ets:match_spec_compile(MS) );
    #{limit := Limit}->
      iterate_limit(gb_sets:next(Itr), Dict, Limit );
    _->
      iterate(gb_sets:next(Itr), Dict )
  end.

iterate_query({K, Itr}, Dict, StopKey, MS, Limit ) when K =< StopKey, Limit > 0->
  Rec = {K, maps:get(K, Dict) },
  case ets:match_spec_run([Rec], MS) of
    [Res]->
      [Res| iterate_query( gb_sets:next(Itr), Dict, StopKey, MS, Limit - 1 )];
    []->
      iterate_query(gb_sets:next(Itr), Dict, StopKey, MS, Limit )
  end;
iterate_query(_, _Dict, _StopKey, _MS, _Limit )->
  [].

iterate_ms_stop({K,Itr}, Dict, StopKey, MS) when K =< StopKey->
  Rec = {K, maps:get(K, Dict) },
  case ets:match_spec_run([Rec], MS) of
    [Res]->
      [Res| iterate_ms_stop( gb_sets:next(Itr), Dict, StopKey, MS )];
    []->
      iterate_ms_stop( gb_sets:next(Itr), Dict, StopKey, MS )
  end;
iterate_ms_stop(_, _Dict, _StopKey, _MS )->
  [].

iterate_stop_limit({K,Itr}, Dict, StopKey, Limit ) when K =< StopKey, Limit > 0->
  [{K,maps:get(K, Dict) }| iterate_stop_limit( gb_sets:next(Itr), Dict, StopKey, Limit -1 )];
iterate_stop_limit(_, _Dict, _StopKey, _Limit )->
  [].

iterate_stop({K, Itr}, Dict, StopKey ) when K =< StopKey->
  [{K, maps:get(K, Dict) }| iterate_stop( gb_sets:next(Itr), Dict, StopKey )];
iterate_stop(_, _Dict, _StopKey )->
  [].

iterate_ms_limit({K,Itr}, Dict, MS, Limit ) when Limit >0->
  Rec = {K, maps:get(K, Dict)},
  case ets:match_spec_run([Rec], MS) of
    [Res]->
      [Res| iterate_ms_limit( gb_sets:next(Itr), Dict, MS, Limit - 1 )];
    []->
      iterate_ms_limit( gb_sets:next(Itr), Dict, MS, Limit )
  end;
iterate_ms_limit(_, _Dict, _MS, _Limit )->
  [].

iterate_ms({K, Itr}, Dict, MS )->
  Rec = {K, maps:get(K, Dict)},
  case ets:match_spec_run([Rec], MS) of
    [Res]->
      [Res| iterate_ms( gb_sets:next(Itr), Dict, MS )];
    []->
      iterate_ms( gb_sets:next(Itr), Dict, MS )
  end;
iterate_ms(_, _Dict, _MS )->
  [].

iterate_limit({K, Itr}, Dict, Limit) when Limit >0->
  [{K, maps:get(K, Dict)} | iterate_limit( gb_sets:next(Itr), Dict, Limit-1 ) ];
iterate_limit(_, _Dict, _Limit )->
  [].

iterate({K,Itr}, Dict)->
  [{K, maps:get(K, Dict)} | iterate( gb_sets:next(Itr), Dict ) ];
iterate(_, _Dict )->
  [].

%----------------------FOLD LEFT------------------------------------------
foldl( #ref{ pterm = PTerm }, Query, UserFun, InAcc )->
  #data{ dict = Dict, index = Index } = persistent_term:get( PTerm ),

  Itr =
    case Query of
      #{start := Start}-> gb_sets:iterator_from(Start, Index, ordered);
      _-> gb_sets:iterator( Index, ordered )
    end,

  Fun =
    case Query of
      #{ms:=MS}->
        CompiledMS = ets:match_spec_compile(MS),
        fun(Rec,Acc)->
          case ets:match_spec_run([Rec], CompiledMS) of
            [Res]->
              UserFun(Res,Acc);
            []->
              Acc
          end
        end;
      _->
        UserFun
    end,

  try
    case Query of
      #{ stop:=Stop }->
        do_foldl_stop( gb_sets:next(Itr), Dict, Fun, InAcc, Stop);
      _->
        do_foldl( gb_sets:next(Itr), Dict, Fun, InAcc )
    end
  catch
    {stop,Acc}->Acc
  end.

do_foldl_stop( {Key, Itr}, Dict, Fun, InAcc, StopKey ) when Key =< StopKey->
  Rec = {Key, maps:get(Key, Dict)},
  Acc = Fun( Rec, InAcc ),
  do_foldl_stop( gb_sets:next(Itr), Dict, Fun, Acc, StopKey  );
do_foldl_stop(_, _Dict, _Fun, Acc, _StopKey)->
  Acc.


do_foldl({Key,Itr}, Dict, Fun, InAcc )->
  Rec = {Key, maps:get(Key, Dict)},
  Acc = Fun( Rec, InAcc ),
  do_foldl(gb_sets:next(Itr), Dict, Fun, Acc );
do_foldl(_, _Dict, _Fun, Acc )->
  Acc.

%----------------------FOLD RIGHT------------------------------------------
foldr( #ref{ pterm = PTerm }, Query, UserFun, InAcc )->
  #data{ dict = Dict, index = Index } = persistent_term:get( PTerm ),

  Itr =
    case Query of
      #{start := Start}-> gb_sets:iterator_from(Start, Index, reversed);
      _-> gb_sets:iterator( Index, reversed )
    end,

  Fun =
    case Query of
      #{ms:=MS}->
        CompiledMS = ets:match_spec_compile(MS),
        fun(Rec,Acc)->
          case ets:match_spec_run([Rec], CompiledMS) of
            [Res]->
              UserFun(Res,Acc);
            []->
              Acc
          end
        end;
      _->
        UserFun
    end,

  try
    case Query of
      #{ stop:=Stop }->
        do_foldr_stop( gb_sets:next(Itr), Dict, Fun, InAcc, Stop);
      _->
        do_foldr( gb_sets:next(Itr), Dict, Fun, InAcc )
    end
  catch
    {stop,Acc}-> Acc
  end.

do_foldr_stop( {Key, Itr}, Dict, Fun, InAcc, StopKey ) when Key >= StopKey->
  Rec = {Key, maps:get(Key, Dict)},
  Acc = Fun( Rec, InAcc ),
  do_foldr_stop( gb_sets:next(Itr), Dict, Fun, Acc, StopKey  );
do_foldr_stop(_, _Dict, _Fun, Acc, _StopKey)->
  Acc.

do_foldr( {Key,Itr}, Dict, Fun, InAcc )->
  Rec = {Key, maps:get(Key, Dict)},
  Acc = Fun( Rec, InAcc ),
  do_foldr( gb_sets:next(Itr), Dict, Fun, Acc  );
do_foldr(_, _Dict, _Fun, Acc )->
  Acc.

%%=================================================================
%%	COPY
%%=================================================================
copy(Ref, Fun, InAcc)->
  foldl(Ref, #{}, Fun, InAcc).

dump_batch(Ref, KVs)->
  locked_update(Ref, fun(Data)-> do_write(Data, KVs) end).

%%=================================================================
%%	TRANSACTION API
%%=================================================================
commit(#ref{ pool = Pool } = Ref, Write, Delete)
  when Pool =:= disabled; (length(Write)+length(Delete)) > ?BYPASS_BATCH_SIZE ->
  locked_update(
    Ref,
    fun(Data)->
      do_delete(do_write(Data, Write), Delete)
    end
  );
commit(#ref{ pool = Pool }, Write, Delete)->
  zaya_pool:call(Pool, [{write, Write}, {delete, Delete}]).

prepare_rollback(#ref{ pterm = PTerm }, Write, Delete)->
  #data{ dict = Dict } = persistent_term:get( PTerm ),
  {W_acc0, D_acc} = rollback_write(Write, Dict, {[],[]}),
  W_acc = rollback_delete(Delete, Dict, W_acc0),
  {W_acc, D_acc}.

rollback_write([{K,V}|Rest], Dict, Acc0 = {W_acc,D_acc})->
  Acc =
    case maps:find(K, Dict) of
      {ok,V}-> Acc0;
      {ok,V0}-> {[{K,V0}|W_acc], D_acc};
      _-> {W_acc, [K|D_acc]}
    end,
  rollback_write(Rest, Dict, Acc);
rollback_write([], _Dict, Acc)->
  Acc.

rollback_delete([K|Rest], Dict, Acc0)->
  Acc =
    case maps:find(K, Dict) of
      {ok,V} -> [{K,V}|Acc0];
      _-> Acc0
    end,
  rollback_delete(Rest, Dict, Acc);
rollback_delete([], _Dict, Acc)->
  Acc.

is_persistent()->
  false.

%%=================================================================
%%	POOL API
%%=================================================================
pool_batch(Ref, Requests)->
  locked_update(Ref, fun(Data)-> pool_batch(Requests, Data, _Writes = []) end).

pool_batch([{write, KVs}|Rest], Data, Writes)->
  pool_batch(Rest, Data, [KVs|Writes]);
pool_batch(Requests, Data, [_|_]=Writes)->
  KVs = lists:append(lists:reverse(Writes)),
  pool_batch(Requests, do_write(Data, KVs), []);
pool_batch([{delete, Keys}|Rest], Data, Writes)->
  pool_batch(Rest, do_delete(Data, Keys), Writes);
pool_batch([], Data, [])->
  Data.

%%=================================================================
%%	INFO
%%=================================================================
get_size( #ref{ pterm = PTerm } )->
  Data = persistent_term:get( PTerm ),
  size( term_to_binary( Data ) ).

%%=================================================================
%%	INTERNAL UTILITIES
%%=================================================================
locked_update(#ref{ pterm = PTerm }, Update)->
  {ok, LockRef} = elock:lock(?locks( PTerm ), PTerm, [node()]),
  try
    Data0 = persistent_term:get( PTerm ),
    Data = Update(Data0),
    persistent_term:put( PTerm, Data ),
    ok
  after
    elock:unlock(LockRef)
  end.

open_pool(Ref, #{pool := disabled})->
  Ref#ref{pool = disabled};
open_pool(Ref, Params) when is_map(Params)->
  {ok, Pool} = zaya_pool:start_link(pool_params(Ref#ref{pool = disabled}, Params)),
  Ref#ref{pool = Pool}.

close_pool(undefined)->
  ok;
close_pool(disabled)->
  ok;
close_pool(Pool)->
  zaya_pool:stop(Pool).

pool_params(Ref, Params) when is_map(Params)->
  maps:merge(
    maps:get(pool, Params, #{}),
    #{
      ref => Ref,
      module => ?MODULE
    }
  ).
