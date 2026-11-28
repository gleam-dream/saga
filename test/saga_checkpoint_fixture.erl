-module(saga_checkpoint_fixture).
-export([shape/1,as_format/2]).

%% The format and the saved correlation of a checkpoint's run record.
shape(Bytes) ->
    {header,_,{envelope,Format,_,_,_,_,_,_,Correlation}} = binary_to_term(Bytes),
    {Format,Correlation}.

%% The run record rewritten with the envelope of an earlier format: format 1
%% had no correlation field, format 2 carried one.
as_format(1,Bytes) ->
    {header,Count,{envelope,_,Ref,Stamp,Input,Snapshot,Outcome,Issue,_}} = binary_to_term(Bytes),
    term_to_binary({header,Count,{envelope,1,Ref,Stamp,Input,Snapshot,Outcome,Issue}});
as_format(2,Bytes) ->
    {header,Count,{envelope,_,Ref,Stamp,Input,Snapshot,Outcome,Issue,Correlation}} = binary_to_term(Bytes),
    term_to_binary({header,Count,{envelope,2,Ref,Stamp,Input,Snapshot,Outcome,Issue,Correlation}}).
