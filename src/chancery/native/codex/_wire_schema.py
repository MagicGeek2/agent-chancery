"""Validation keywords from the 0.174.0 experimental app-server schema.

The reply/notification payload schemas recorded by C are combined here.
Definitions with identical names are shared. Draft-07 annotations (titles,
descriptions, defaults and formats) are omitted. Ordinary additional fields
remain allowed wherever the input schema leaves an object open.
Version annotations remain optional and open to legacy values, as in the
0.171/0.172 evidence readers.
"""

METHOD_SCHEMAS = {
    'turn/steer': {
        'properties': {'turnId': {'type': 'string'}},
        'required': ['turnId'],
        'type': 'object',
    },
    'initialize': {
        'properties': {
            'codexHome': {'allOf': [{'$ref': '#/definitions/AbsolutePathBuf'}]},
            'platformFamily': {'type': 'string'},
            'platformOs': {'type': 'string'},
            'userAgent': {'type': 'string'},
        },
        'required': ['codexHome', 'platformFamily', 'platformOs', 'userAgent'],
        'type': 'object',
    },
    'item/completed': {
        'properties': {
            'completedAtMs': {'type': 'integer'},
            'contentTokenCount': {'minimum': 0.0, 'type': ['integer', 'null']},
            'item': {'$ref': '#/definitions/ThreadItem'},
            'threadId': {'type': 'string'},
            'turnId': {'type': 'string'},
        },
        'required': ['completedAtMs', 'item', 'threadId', 'turnId'],
        'type': 'object',
    },
    'item/started': {
        'properties': {
            'item': {'$ref': '#/definitions/ThreadItem'},
            'startedAtMs': {'type': 'integer'},
            'threadId': {'type': 'string'},
            'turnId': {'type': 'string'},
        },
        'required': ['item', 'startedAtMs', 'threadId', 'turnId'],
        'type': 'object',
    },
    'thread/items/list': {
        'properties': {
            'backwardsCursor': {'type': ['string', 'null']},
            'data': {'items': {'$ref': '#/definitions/ThreadItemEntry'}, 'type': 'array'},
            'nextCursor': {'type': ['string', 'null']},
        },
        'required': ['data'],
        'type': 'object',
    },
    'thread/items/read': {
        'properties': {'data': {'items': {'$ref': '#/definitions/ThreadItemEntry'}, 'type': 'array'}},
        'required': ['data'],
        'type': 'object',
    },
    'thread/read': {
        'properties': {
            'readState': {'anyOf': [{'$ref': '#/definitions/ThreadReadState'}, {'type': 'null'}]},
            'thread': {'$ref': '#/definitions/Thread'},
        },
        'required': ['thread'],
        'type': 'object',
    },
    'thread/resume': {
        'properties': {
            'activePermissionProfile': {'anyOf': [{'$ref': '#/definitions/ActivePermissionProfile'}, {'type': 'null'}]},
            'approvalPolicy': {'$ref': '#/definitions/AskForApproval'},
            'approvalsReviewer': {'allOf': [{'$ref': '#/definitions/ApprovalsReviewer'}]},
            'collaborationMode': {'anyOf': [{'$ref': '#/definitions/CollaborationMode'}, {'type': 'null'}]},
            'cwd': {'$ref': '#/definitions/AbsolutePathBuf'},
            'disabledPluginIds': {'items': {'type': 'string'}, 'type': 'array'},
            'initialTurnsPage': {'anyOf': [{'$ref': '#/definitions/TurnsPage'}, {'type': 'null'}]},
            'instructionSources': {'items': {'$ref': '#/definitions/LegacyAppPathString'}, 'type': 'array'},
            'itemsBackwardsCursor': {'type': ['string', 'null']},
            'model': {'type': 'string'},
            'modelProvider': {'type': 'string'},
            'multiAgentMode': {'allOf': [{'$ref': '#/definitions/MultiAgentMode'}]},
            'reasoningEffort': {'anyOf': [{'$ref': '#/definitions/ReasoningEffort'}, {'type': 'null'}]},
            'runtimeWorkspaceRoots': {'items': {'$ref': '#/definitions/AbsolutePathBuf'}, 'type': 'array'},
            'sandbox': {'allOf': [{'$ref': '#/definitions/SandboxPolicy'}]},
            'serviceTier': {'type': ['string', 'null']},
            'thread': {'$ref': '#/definitions/Thread'},
            'turnsBackwardsCursor': {'type': ['string', 'null']},
        },
        'required': [
            'approvalPolicy',
            'approvalsReviewer',
            'cwd',
            'model',
            'modelProvider',
            'sandbox',
            'thread',
        ],
        'type': 'object',
    },
    'thread/settings/updated': {
        'properties': {
            'threadId': {'type': 'string'},
            'threadSettings': {'$ref': '#/definitions/ThreadSettings'},
        },
        'required': ['threadId', 'threadSettings'],
        'type': 'object',
    },
    'thread/start': {
        'properties': {
            'activePermissionProfile': {'anyOf': [{'$ref': '#/definitions/ActivePermissionProfile'}, {'type': 'null'}]},
            'approvalPolicy': {'$ref': '#/definitions/AskForApproval'},
            'approvalsReviewer': {'allOf': [{'$ref': '#/definitions/ApprovalsReviewer'}]},
            'cwd': {'$ref': '#/definitions/AbsolutePathBuf'},
            'disabledPluginIds': {'items': {'type': 'string'}, 'type': 'array'},
            'instructionSources': {'items': {'$ref': '#/definitions/LegacyAppPathString'}, 'type': 'array'},
            'model': {'type': 'string'},
            'modelProvider': {'type': 'string'},
            'multiAgentMode': {'allOf': [{'$ref': '#/definitions/MultiAgentMode'}]},
            'reasoningEffort': {'anyOf': [{'$ref': '#/definitions/ReasoningEffort'}, {'type': 'null'}]},
            'runtimeWorkspaceRoots': {'items': {'$ref': '#/definitions/AbsolutePathBuf'}, 'type': 'array'},
            'sandbox': {'allOf': [{'$ref': '#/definitions/SandboxPolicy'}]},
            'serviceTier': {'type': ['string', 'null']},
            'thread': {'$ref': '#/definitions/Thread'},
        },
        'required': [
            'approvalPolicy',
            'approvalsReviewer',
            'cwd',
            'model',
            'modelProvider',
            'sandbox',
            'thread',
        ],
        'type': 'object',
    },
    'thread/started': {
        'properties': {'thread': {'$ref': '#/definitions/Thread'}},
        'required': ['thread'],
        'type': 'object',
    },
    'thread/status/changed': {
        'properties': {'status': {'$ref': '#/definitions/ThreadStatus'}, 'threadId': {'type': 'string'}},
        'required': ['status', 'threadId'],
        'type': 'object',
    },
    'thread/turns/list': {
        'properties': {
            'backwardsCursor': {'type': ['string', 'null']},
            'data': {'items': {'$ref': '#/definitions/Turn'}, 'type': 'array'},
            'nextCursor': {'type': ['string', 'null']},
        },
        'required': ['data'],
        'type': 'object',
    },
    'turn/completed': {
        'properties': {'threadId': {'type': 'string'}, 'turn': {'$ref': '#/definitions/Turn'}},
        'required': ['threadId', 'turn'],
        'type': 'object',
    },
    'turn/diff/updated': {
        'properties': {'diff': {'type': 'string'}, 'threadId': {'type': 'string'}, 'turnId': {'type': 'string'}},
        'required': ['diff', 'threadId', 'turnId'],
        'type': 'object',
    },
    'turn/interrupt': {'type': 'object'},
    'thread/settings/update': {'type': 'object'},
    'turn/plan/updated': {
        'properties': {
            'explanation': {'type': ['string', 'null']},
            'plan': {'items': {
                'properties': {
                    'status': {'enum': ['pending', 'inProgress', 'completed'], 'type': 'string'},
                    'step': {'type': 'string'},
                },
                'required': ['status', 'step'],
                'type': 'object',
            }, 'type': 'array'},
            'threadId': {'type': 'string'},
            'turnId': {'type': 'string'},
        },
        'required': ['plan', 'threadId', 'turnId'],
        'type': 'object',
    },
    'turn/start': {
        'properties': {'turn': {'$ref': '#/definitions/Turn'}},
        'required': ['turn'],
        'type': 'object',
    },
    'turn/started': {
        'properties': {'threadId': {'type': 'string'}, 'turn': {'$ref': '#/definitions/Turn'}},
        'required': ['threadId', 'turn'],
        'type': 'object',
    },
}


DEFINITIONS = {
    'AbsolutePathBuf': {'type': 'string'},
    'ActivePermissionProfile': {
        'properties': {'extends': {'type': ['string', 'null']}, 'id': {'type': 'string'}},
        'required': ['id'],
        'type': 'object',
    },
    'AgentMessageDelivery': {'enum': ['async'], 'type': 'string'},
    'AgentMessageDisplay': {
        'oneOf': [
            {
                'properties': {
                    'annotation': {
                        'anyOf': [{'$ref': '#/definitions/AnswerAnnotation'}, {'type': 'null'}],
                    },
                    'mode': {'enum': ['show'], 'type': 'string'},
                    'trustedContacts': {'$ref': '#/definitions/TrustedContacts'},
                    'version': {'type': 'integer'},
                },
                'required': ['mode', 'trustedContacts'],
                'type': 'object',
            },
            {
                'properties': {
                    'mode': {'enum': ['hide'], 'type': 'string'},
                    'replacement': {'$ref': '#/definitions/AnswerReplacement'},
                    'version': {'type': 'integer'},
                },
                'required': ['mode', 'replacement'],
                'type': 'object',
            },
            {
                'properties': {
                    'mode': {'enum': ['block'], 'type': 'string'},
                    'reason': {'$ref': '#/definitions/BlockReason'},
                    'version': {'type': 'integer'},
                },
                'required': ['mode', 'reason'],
                'type': 'object',
            },
        ],
    },
    'AgentMessageModeration': {
        'properties': {
            'display': {'anyOf': [{'$ref': '#/definitions/AgentMessageDisplay'}, {'type': 'null'}]},
            'moderated': {'type': 'boolean'},
            'promptWellbeingResults': {'items': {'$ref': '#/definitions/PromptWellbeingResult'},
                                       'type': ['array', 'null']},
        },
        'required': ['moderated'],
        'type': 'object',
    },
    'AgentPath': {'type': 'string'},
    'AnswerAnnotation': {
        'oneOf': [
            {
                'properties': {
                    'kind': {'enum': ['wellbeingHelpline'], 'type': 'string'},
                    'subject': {'$ref': '#/definitions/HelplineSubject'},
                },
                'required': ['kind', 'subject'],
                'type': 'object',
            },
        ],
    },
    'AnswerReplacement': {
        'oneOf': [
            {
                'properties': {'kind': {'enum': ['wellbeingPromptHelpline'], 'type': 'string'}},
                'required': ['kind'],
                'type': 'object',
            },
        ],
    },
    'ApprovalsReviewer': {'enum': ['user', 'auto_review', 'guardian_subagent'], 'type': 'string'},
    'AskForApproval': {
        'oneOf': [
            {'enum': ['untrusted', 'on-request', 'never'], 'type': 'string'},
            {
                'additionalProperties': False,
                'properties': {
                    'granular': {
                        'properties': {
                            'mcp_elicitations': {'type': 'boolean'},
                            'request_permissions': {'type': 'boolean'},
                            'rules': {'type': 'boolean'},
                            'sandbox_approval': {'type': 'boolean'},
                            'skill_approval': {'type': 'boolean'},
                        },
                        'required': ['mcp_elicitations', 'rules', 'sandbox_approval'],
                        'type': 'object',
                    },
                },
                'required': ['granular'],
                'type': 'object',
            },
        ],
    },
    'AsyncUserInputQuestion': {
        'additionalProperties': False,
        'properties': {
            'options': {'items': {'type': 'string'}, 'type': ['array', 'null']},
            'title': {'type': 'string'},
        },
        'required': ['title'],
        'type': 'object',
    },
    'BlockReason': {
        'oneOf': [
            {
                'properties': {
                    'kind': {'enum': ['protection'], 'type': 'string'},
                    'protectionType': {'type': 'string'},
                },
                'required': ['kind', 'protectionType'],
                'type': 'object',
            },
            {
                'properties': {
                    'kind': {'enum': ['cyber'], 'type': 'string'},
                    'trustedAccess': {'type': ['boolean', 'null']},
                },
                'required': ['kind'],
                'type': 'object',
            },
        ],
    },
    'ByteRange': {
        'properties': {
            'end': {'minimum': 0.0, 'type': 'integer'},
            'start': {'minimum': 0.0, 'type': 'integer'},
        },
        'required': ['end', 'start'],
        'type': 'object',
    },
    'CodexErrorInfo': {
        'anyOf': [
            {
                'enum': [
                    'contextWindowExceeded',
                    'sessionBudgetExceeded',
                    'usageLimitExceeded',
                    'apiKeySpendLimitExceeded',
                    'projectSpendLimitExceeded',
                    'organizationSpendLimitExceeded',
                    'rateLimitExceeded',
                    'flexUnavailable',
                    'serverOverloaded',
                    'modelNotFound',
                    'policyCapacityUnavailable',
                    'cyberPolicy',
                    'bioPolicy',
                    'misalignmentPolicyViolation',
                    'tooManyDenials',
                    'internalServerError',
                    'unauthorized',
                    'badRequest',
                    'threadRollbackFailed',
                    'sandboxError',
                    'other',
                ],
                'type': 'string',
            },
            {'enum': ['inferenceHookDenied'], 'type': 'string'},
            {
                'additionalProperties': False,
                'properties': {
                    'httpConnectionFailed': {
                        'properties': {'httpStatusCode': {'minimum': 0.0, 'type': ['integer', 'null']}},
                        'type': 'object',
                    },
                },
                'required': ['httpConnectionFailed'],
                'type': 'object',
            },
            {
                'additionalProperties': False,
                'properties': {
                    'responseStreamConnectionFailed': {
                        'properties': {'httpStatusCode': {'minimum': 0.0, 'type': ['integer', 'null']}},
                        'type': 'object',
                    },
                },
                'required': ['responseStreamConnectionFailed'],
                'type': 'object',
            },
            {
                'additionalProperties': False,
                'properties': {
                    'responseStreamDisconnected': {
                        'properties': {'httpStatusCode': {'minimum': 0.0, 'type': ['integer', 'null']}},
                        'type': 'object',
                    },
                },
                'required': ['responseStreamDisconnected'],
                'type': 'object',
            },
            {
                'additionalProperties': False,
                'properties': {
                    'responseTooManyFailedAttempts': {
                        'properties': {'httpStatusCode': {'minimum': 0.0, 'type': ['integer', 'null']}},
                        'type': 'object',
                    },
                },
                'required': ['responseTooManyFailedAttempts'],
                'type': 'object',
            },
            {
                'additionalProperties': False,
                'properties': {
                    'activeTurnNotSteerable': {
                        'properties': {'turnKind': {'$ref': '#/definitions/NonSteerableTurnKind'}},
                        'required': ['turnKind'],
                        'type': 'object',
                    },
                },
                'required': ['activeTurnNotSteerable'],
                'type': 'object',
            },
            {'type': ['string', 'object']},
        ],
    },
    'CollabAgentState': {
        'properties': {
            'message': {'type': ['string', 'null']},
            'status': {'$ref': '#/definitions/CollabAgentStatus'},
        },
        'required': ['status'],
        'type': 'object',
    },
    'CollabAgentStatus': {
        'enum': [
            'pendingInit',
            'running',
            'interrupted',
            'completed',
            'errored',
            'shutdown',
            'notFound',
        ],
        'type': 'string',
    },
    'CollabAgentTool': {
        'enum': [
            'spawnAgent',
            'sendInput',
            'resumeAgent',
            'wait',
            'closeAgent',
            'sendMessage',
            'followupTask',
            'interruptAgent',
            'listAgents',
        ],
        'type': 'string',
    },
    'CollabAgentToolCallStatus': {'enum': ['inProgress', 'completed', 'failed', 'interrupted'], 'type': 'string'},
    'CollaborationMode': {
        'properties': {
            'mode': {'$ref': '#/definitions/ModeKind'},
            'settings': {'$ref': '#/definitions/Settings'},
        },
        'required': ['mode', 'settings'],
        'type': 'object',
    },
    'CommandAction': {
        'oneOf': [
            {
                'properties': {
                    'command': {'type': 'string'},
                    'name': {'type': 'string'},
                    'path': {'$ref': '#/definitions/LegacyAppPathString'},
                    'type': {'enum': ['read'], 'type': 'string'},
                },
                'required': ['command', 'name', 'path', 'type'],
                'type': 'object',
            },
            {
                'properties': {
                    'command': {'type': 'string'},
                    'path': {'type': ['string', 'null']},
                    'type': {'enum': ['listFiles'], 'type': 'string'},
                },
                'required': ['command', 'type'],
                'type': 'object',
            },
            {
                'properties': {
                    'command': {'type': 'string'},
                    'path': {'type': ['string', 'null']},
                    'query': {'type': ['string', 'null']},
                    'type': {'enum': ['search'], 'type': 'string'},
                },
                'required': ['command', 'type'],
                'type': 'object',
            },
            {
                'properties': {
                    'command': {'type': 'string'},
                    'type': {'enum': ['unknown'], 'type': 'string'},
                },
                'required': ['command', 'type'],
                'type': 'object',
            },
        ],
    },
    'CommandExecutionSource': {
        'enum': ['agent', 'userShell', 'unifiedExecStartup', 'unifiedExecInteraction'],
        'type': 'string',
    },
    'CommandExecutionStatus': {'enum': ['inProgress', 'completed', 'failed', 'declined'], 'type': 'string'},
    'DynamicToolCallOutputContentItem': {
        'oneOf': [
            {
                'properties': {
                    'text': {'type': 'string'},
                    'type': {'enum': ['inputText'], 'type': 'string'},
                },
                'required': ['text', 'type'],
                'type': 'object',
            },
            {
                'properties': {
                    'imageUrl': {'type': 'string'},
                    'type': {'enum': ['inputImage'], 'type': 'string'},
                },
                'required': ['imageUrl', 'type'],
                'type': 'object',
            },
            {
                'properties': {
                    'audioUrl': {'type': 'string'},
                    'type': {'enum': ['inputAudio'], 'type': 'string'},
                },
                'required': ['audioUrl', 'type'],
                'type': 'object',
            },
        ],
    },
    'DynamicToolCallStatus': {'enum': ['inProgress', 'completed', 'failed'], 'type': 'string'},
    'FileUpdateChange': {
        'properties': {
            'diff': {'type': 'string'},
            'kind': {'$ref': '#/definitions/PatchChangeKind'},
            'path': {'type': 'string'},
        },
        'required': ['diff', 'kind', 'path'],
        'type': 'object',
    },
    'FunctionCallOutputBody': {
        'anyOf': [
            {'type': 'string'},
            {
                'items': {'$ref': '#/definitions/FunctionCallOutputContentItem'},
                'type': 'array',
            },
        ],
    },
    'FunctionCallOutputContentItem': {
        'oneOf': [
            {
                'properties': {
                    'text': {'type': 'string'},
                    'type': {'enum': ['input_text'], 'type': 'string'},
                },
                'required': ['text', 'type'],
                'type': 'object',
            },
            {
                'anyOf': [
                    {
                        'properties': {'image_url': {'type': 'string'}},
                        'required': ['image_url'],
                        'type': 'object',
                    },
                    {
                        'properties': {'file_id': {'type': 'string'}},
                        'required': ['file_id'],
                        'type': 'object',
                    },
                ],
                'properties': {
                    'detail': {'anyOf': [{'$ref': '#/definitions/ImageDetail'}, {'type': 'null'}]},
                    'type': {'enum': ['input_image'], 'type': 'string'},
                },
                'required': ['type'],
                'type': 'object',
            },
            {
                'anyOf': [
                    {
                        'properties': {'audio_url': {'type': 'string'}},
                        'required': ['audio_url'],
                        'type': 'object',
                    },
                    {
                        'properties': {'file_id': {'type': 'string'}},
                        'required': ['file_id'],
                        'type': 'object',
                    },
                ],
                'properties': {'type': {'enum': ['input_audio'], 'type': 'string'}},
                'required': ['type'],
                'type': 'object',
            },
            {
                'properties': {
                    'encrypted_content': {'type': 'string'},
                    'type': {'enum': ['encrypted_content'], 'type': 'string'},
                },
                'required': ['encrypted_content', 'type'],
                'type': 'object',
            },
        ],
    },
    'GitInfo': {
        'properties': {
            'branch': {'type': ['string', 'null']},
            'originUrl': {'type': ['string', 'null']},
            'sha': {'type': ['string', 'null']},
        },
        'type': 'object',
    },
    'HelplineSubject': {'enum': ['answer', 'prompt'], 'type': 'string'},
    'HookPromptFragment': {
        'properties': {'hookRunId': {'type': 'string'}, 'text': {'type': 'string'}},
        'required': ['hookRunId', 'text'],
        'type': 'object',
    },
    'ImageDetail': {'enum': ['auto', 'low', 'high', 'original'], 'type': 'string'},
    'ImageGenerationFailure': {
        'oneOf': [
            {
                'properties': {
                    'limitId': {'type': 'string'},
                    'resetsAt': {'type': ['integer', 'null']},
                    'type': {'enum': ['usageLimitExceeded'], 'type': 'string'},
                },
                'required': ['limitId', 'type'],
                'type': 'object',
            },
        ],
    },
    'ImageGenerationInputImage': {
        'properties': {'path': {'$ref': '#/definitions/AbsolutePathBuf'}, 'sha256': {'type': 'string'}},
        'required': ['path', 'sha256'],
        'type': 'object',
    },
    'LegacyAppPathString': {'type': 'string'},
    'McpAppDisplayMode': {'enum': ['inline', 'fullscreen'], 'type': 'string'},
    'McpAppUi': {
        'properties': {
            'preferredModelDisplayMode': {'$ref': '#/definitions/McpAppDisplayMode'},
            'resourceUri': {'type': 'string'},
        },
        'required': ['preferredModelDisplayMode', 'resourceUri'],
        'type': 'object',
    },
    'McpToolCallAppContext': {
        'properties': {
            'actionName': {'type': ['string', 'null']},
            'appName': {'type': ['string', 'null']},
            'connectorId': {'type': 'string'},
            'linkId': {'type': ['string', 'null']},
            'resourceUri': {'type': ['string', 'null']},
        },
        'required': ['connectorId'],
        'type': 'object',
    },
    'McpToolCallError': {
        'properties': {'message': {'type': 'string'}},
        'required': ['message'],
        'type': 'object',
    },
    'McpToolCallResult': {
        'properties': {
            '_meta': True,
            'content': {'items': True, 'type': 'array'},
            'structuredContent': True,
        },
        'required': ['content'],
        'type': 'object',
    },
    'McpToolCallStatus': {'enum': ['inProgress', 'completed', 'failed'], 'type': 'string'},
    'MemoryCitation': {
        'properties': {
            'entries': {'items': {'$ref': '#/definitions/MemoryCitationEntry'}, 'type': 'array'},
            'threadIds': {'items': {'type': 'string'}, 'type': 'array'},
        },
        'required': ['entries', 'threadIds'],
        'type': 'object',
    },
    'MemoryCitationEntry': {
        'properties': {
            'lineEnd': {'minimum': 0.0, 'type': 'integer'},
            'lineStart': {'minimum': 0.0, 'type': 'integer'},
            'note': {'type': 'string'},
            'path': {'type': 'string'},
        },
        'required': ['lineEnd', 'lineStart', 'note', 'path'],
        'type': 'object',
    },
    'MessagePhase': {
        'oneOf': [
            {'enum': ['commentary'], 'type': 'string'},
            {'enum': ['partial_answer'], 'type': 'string'},
            {'enum': ['final_answer'], 'type': 'string'},
        ],
    },
    'MisalignmentErrorDetails': {
        'properties': {
            'detailedExplanation': {'type': ['string', 'null']},
            'errorType': {'type': ['string', 'null']},
            'reviewTarget': {'type': ['string', 'null']},
            'steer': {'anyOf': [{'$ref': '#/definitions/MisalignmentSteer'}, {'type': 'null'}]},
        },
        'type': 'object',
    },
    'MisalignmentSteer': {
        'properties': {'message': {'type': 'string'}},
        'required': ['message'],
        'type': 'object',
    },
    'ModeKind': {'enum': ['plan', 'default'], 'type': 'string'},
    'MultiAgentMode': {
        'oneOf': [
            {'enum': ['explicitRequestOnly', 'proactive'], 'type': 'string'},
            {
                'additionalProperties': False,
                'properties': {'custom': {'type': 'string'}},
                'required': ['custom'],
                'type': 'object',
            },
        ],
    },
    'NetworkAccess': {'enum': ['restricted', 'enabled'], 'type': 'string'},
    'NonSteerableTurnKind': {'enum': ['review', 'compact'], 'type': 'string'},
    'PatchApplyStatus': {'enum': ['inProgress', 'completed', 'failed', 'declined'], 'type': 'string'},
    'PatchChangeKind': {
        'oneOf': [
            {
                'properties': {'type': {'enum': ['add'], 'type': 'string'}},
                'required': ['type'],
                'type': 'object',
            },
            {
                'properties': {'type': {'enum': ['delete'], 'type': 'string'}},
                'required': ['type'],
                'type': 'object',
            },
            {
                'properties': {
                    'move_path': {'type': ['string', 'null']},
                    'type': {'enum': ['update'], 'type': 'string'},
                },
                'required': ['type'],
                'type': 'object',
            },
        ],
    },
    'Personality': {'enum': ['none', 'friendly', 'pragmatic'], 'type': 'string'},
    'PromptWellbeingResult': {
        'properties': {
            'inputItemId': {'type': 'string'},
            'labels': {'items': {'type': 'string'}, 'type': 'array'},
            'scores': {'additionalProperties': {'type': 'number'}, 'type': 'object'},
        },
        'required': ['inputItemId', 'labels', 'scores'],
        'type': 'object',
    },
    'ReasoningEffort': {'minLength': 1, 'type': 'string'},
    'ReasoningSummary': {
        'oneOf': [
            {'enum': ['auto', 'concise', 'detailed'], 'type': 'string'},
            {'enum': ['none'], 'type': 'string'},
        ],
    },
    'SandboxPolicy': {
        'oneOf': [
            {
                'properties': {'type': {'enum': ['dangerFullAccess'], 'type': 'string'}},
                'required': ['type'],
                'type': 'object',
            },
            {
                'properties': {
                    'networkAccess': {'type': 'boolean'},
                    'type': {'enum': ['readOnly'], 'type': 'string'},
                },
                'required': ['type'],
                'type': 'object',
            },
            {
                'properties': {
                    'networkAccess': {'allOf': [{'$ref': '#/definitions/NetworkAccess'}]},
                    'type': {'enum': ['externalSandbox'], 'type': 'string'},
                },
                'required': ['type'],
                'type': 'object',
            },
            {
                'properties': {
                    'excludeSlashTmp': {'type': 'boolean'},
                    'excludeTmpdirEnvVar': {'type': 'boolean'},
                    'networkAccess': {'type': 'boolean'},
                    'type': {'enum': ['workspaceWrite'], 'type': 'string'},
                    'writableRoots': {'items': {'$ref': '#/definitions/AbsolutePathBuf'}, 'type': 'array'},
                },
                'required': ['type'],
                'type': 'object',
            },
        ],
    },
    'SessionSource': {
        'oneOf': [
            {'enum': ['cli', 'vscode', 'exec', 'appServer', 'unknown'], 'type': 'string'},
            {
                'additionalProperties': False,
                'properties': {'custom': {'type': 'string'}},
                'required': ['custom'],
                'type': 'object',
            },
            {
                'additionalProperties': False,
                'properties': {'subAgent': {'$ref': '#/definitions/SubAgentSource'}},
                'required': ['subAgent'],
                'type': 'object',
            },
        ],
    },
    'Settings': {
        'properties': {
            'developer_instructions': {'type': ['string', 'null']},
            'model': {'type': 'string'},
            'reasoning_effort': {'anyOf': [{'$ref': '#/definitions/ReasoningEffort'}, {'type': 'null'}]},
        },
        'required': ['model'],
        'type': 'object',
    },
    'SubAgentActivityKind': {'enum': ['started', 'interacted', 'interrupted', 'completed'], 'type': 'string'},
    'SubAgentSource': {
        'oneOf': [
            {'enum': ['review', 'compact', 'memory_consolidation'], 'type': 'string'},
            {
                'additionalProperties': False,
                'properties': {
                    'thread_spawn': {
                        'properties': {
                            'agent_nickname': {'type': ['string', 'null']},
                            'agent_path': {
                                'anyOf': [{'$ref': '#/definitions/AgentPath'}, {'type': 'null'}],
                            },
                            'agent_role': {'type': ['string', 'null']},
                            'depth': {'type': 'integer'},
                            'parent_thread_id': {'$ref': '#/definitions/ThreadId'},
                        },
                        'required': ['depth', 'parent_thread_id'],
                        'type': 'object',
                    },
                },
                'required': ['thread_spawn'],
                'type': 'object',
            },
            {
                'additionalProperties': False,
                'properties': {'other': {'type': 'string'}},
                'required': ['other'],
                'type': 'object',
            },
        ],
    },
    'TextElement': {
        'properties': {
            'byteRange': {'allOf': [{'$ref': '#/definitions/ByteRange'}]},
            'placeholder': {'type': ['string', 'null']},
        },
        'required': ['byteRange'],
        'type': 'object',
    },
    'Thread': {
        'properties': {
            'agentNickname': {'type': ['string', 'null']},
            'agentRole': {'type': ['string', 'null']},
            'attachedToThreadId': {'type': ['string', 'null']},
            'canAcceptDirectInput': {'type': ['boolean', 'null']},
            'cliVersion': {'type': 'string'},
            'createdAt': {'type': 'integer'},
            'cwd': {'allOf': [{'$ref': '#/definitions/AbsolutePathBuf'}]},
            'daybreakEnabled': {'type': ['boolean', 'null']},
            'daybreakProgramPropagationEnrolled': {'type': ['boolean', 'null']},
            'environments': {
                'items': {'$ref': '#/definitions/ThreadEnvironment'},
                'type': ['array', 'null'],
            },
            'ephemeral': {'type': 'boolean'},
            'extra': {'anyOf': [{'$ref': '#/definitions/ThreadExtra'}, {'type': 'null'}]},
            'forkedFromId': {'type': ['string', 'null']},
            'gitInfo': {'anyOf': [{'$ref': '#/definitions/GitInfo'}, {'type': 'null'}]},
            'historyMode': {'allOf': [{'$ref': '#/definitions/ThreadHistoryMode'}]},
            'id': {'type': 'string'},
            'model': {'type': ['string', 'null']},
            'modelProvider': {'type': 'string'},
            'name': {'type': ['string', 'null']},
            'originator': {'type': ['string', 'null']},
            'parentThreadId': {'type': ['string', 'null']},
            'path': {'type': ['string', 'null']},
            'preview': {'type': 'string'},
            'projectId': {'type': ['string', 'null']},
            'reasoningEffort': {'anyOf': [{'$ref': '#/definitions/ReasoningEffort'}, {'type': 'null'}]},
            'recencyAt': {'type': ['integer', 'null']},
            'section': {'anyOf': [{'$ref': '#/definitions/ThreadSection'}, {'type': 'null'}]},
            'sectionEnteredAt': {'type': ['integer', 'null']},
            'sessionId': {'type': 'string'},
            'source': {'allOf': [{'$ref': '#/definitions/SessionSource'}]},
            'status': {'allOf': [{'$ref': '#/definitions/ThreadStatus'}]},
            'threadSource': {'anyOf': [{'$ref': '#/definitions/ThreadSource'}, {'type': 'null'}]},
            'turns': {'items': {'$ref': '#/definitions/Turn'}, 'type': 'array'},
            'updatedAt': {'type': 'integer'},
        },
        'required': [
            'createdAt',
            'cwd',
            'ephemeral',
            'id',
            'modelProvider',
            'preview',
            'projectId',
            'sessionId',
            'source',
            'status',
            'turns',
            'updatedAt',
        ],
        'type': 'object',
    },
    'ThreadActiveFlag': {'enum': ['waitingOnApproval', 'waitingOnUserInput'], 'type': 'string'},
    'ThreadEnvironment': {
        'properties': {
            'cwd': {'$ref': '#/definitions/LegacyAppPathString'},
            'environmentId': {'type': 'string'},
            'runtimeWorkspaceRoots': {'items': {'$ref': '#/definitions/LegacyAppPathString'}, 'type': 'array'},
        },
        'required': ['cwd', 'environmentId', 'runtimeWorkspaceRoots'],
        'type': 'object',
    },
    'ThreadExtra': {'type': 'object'},
    'ThreadHistoryMode': {'enum': ['legacy', 'paginated'], 'type': 'string'},
    'ThreadId': {'type': 'string'},
    'ThreadItem': {
        'oneOf': [
            {
                'properties': {
                    'clientId': {'type': ['string', 'null']},
                    'content': {'items': {'$ref': '#/definitions/UserInput'}, 'type': 'array'},
                    'id': {'type': 'string'},
                    'type': {'enum': ['userMessage'], 'type': 'string'},
                },
                'required': ['content', 'id', 'type'],
                'type': 'object',
            },
            {
                'properties': {
                    'fragments': {'items': {'$ref': '#/definitions/HookPromptFragment'}, 'type': 'array'},
                    'id': {'type': 'string'},
                    'type': {'enum': ['hookPrompt'], 'type': 'string'},
                },
                'required': ['fragments', 'id', 'type'],
                'type': 'object',
            },
            {
                'properties': {
                    'delivery': {
                        'anyOf': [{'$ref': '#/definitions/AgentMessageDelivery'}, {'type': 'null'}],
                    },
                    'id': {'type': 'string'},
                    'memoryCitation': {'anyOf': [{'$ref': '#/definitions/MemoryCitation'}, {'type': 'null'}]},
                    'moderation': {
                        'anyOf': [{'$ref': '#/definitions/AgentMessageModeration'}, {'type': 'null'}],
                    },
                    'phase': {'anyOf': [{'$ref': '#/definitions/MessagePhase'}, {'type': 'null'}]},
                    'questions': {
                        'items': {'$ref': '#/definitions/AsyncUserInputQuestion'},
                        'type': ['array', 'null'],
                    },
                    'text': {'type': 'string'},
                    'type': {'enum': ['agentMessage'], 'type': 'string'},
                },
                'required': ['id', 'text', 'type'],
                'type': 'object',
            },
            {
                'properties': {
                    'id': {'type': 'string'},
                    'name': {'type': 'string'},
                    'namespace': {'type': ['string', 'null']},
                    'output': {'$ref': '#/definitions/FunctionCallOutputBody'},
                    'type': {'enum': ['functionCallOutput'], 'type': 'string'},
                },
                'required': ['id', 'name', 'output', 'type'],
                'type': 'object',
            },
            {
                'properties': {
                    'id': {'type': 'string'},
                    'text': {'type': 'string'},
                    'type': {'enum': ['plan'], 'type': 'string'},
                },
                'required': ['id', 'text', 'type'],
                'type': 'object',
            },
            {
                'properties': {
                    'content': {'items': {'type': 'string'}, 'type': 'array'},
                    'id': {'type': 'string'},
                    'summary': {'items': {'type': 'string'}, 'type': 'array'},
                    'type': {'enum': ['reasoning'], 'type': 'string'},
                },
                'required': ['id', 'type'],
                'type': 'object',
            },
            {
                'properties': {
                    'aggregatedOutput': {'type': ['string', 'null']},
                    'command': {'type': 'string'},
                    'commandActions': {'items': {'$ref': '#/definitions/CommandAction'}, 'type': 'array'},
                    'cwd': {'allOf': [{'$ref': '#/definitions/LegacyAppPathString'}]},
                    'durationMs': {'type': ['integer', 'null']},
                    'exitCode': {'type': ['integer', 'null']},
                    'id': {'type': 'string'},
                    'pluginId': {'type': ['string', 'null']},
                    'processId': {'type': ['string', 'null']},
                    'scriptPath': {'type': ['string', 'null']},
                    'source': {'allOf': [{'$ref': '#/definitions/CommandExecutionSource'}]},
                    'status': {'$ref': '#/definitions/CommandExecutionStatus'},
                    'type': {'enum': ['commandExecution'], 'type': 'string'},
                },
                'required': ['command', 'commandActions', 'cwd', 'id', 'status', 'type'],
                'type': 'object',
            },
            {
                'properties': {
                    'changes': {'items': {'$ref': '#/definitions/FileUpdateChange'}, 'type': 'array'},
                    'id': {'type': 'string'},
                    'status': {'$ref': '#/definitions/PatchApplyStatus'},
                    'type': {'enum': ['fileChange'], 'type': 'string'},
                },
                'required': ['changes', 'id', 'status', 'type'],
                'type': 'object',
            },
            {
                'properties': {
                    'appContext': {
                        'anyOf': [{'$ref': '#/definitions/McpToolCallAppContext'}, {'type': 'null'}],
                    },
                    'arguments': True,
                    'durationMs': {'type': ['integer', 'null']},
                    'environmentId': {'type': ['string', 'null']},
                    'error': {
                        'anyOf': [{'$ref': '#/definitions/McpToolCallError'}, {'type': 'null'}],
                    },
                    'id': {'type': 'string'},
                    'mcpAppResourceUri': {'type': ['string', 'null']},
                    'mcpAppUi': {'anyOf': [{'$ref': '#/definitions/McpAppUi'}, {'type': 'null'}]},
                    'pluginId': {'type': ['string', 'null']},
                    'readOnlyHint': {'type': ['boolean', 'null']},
                    'result': {
                        'anyOf': [{'$ref': '#/definitions/McpToolCallResult'}, {'type': 'null'}],
                    },
                    'server': {'type': 'string'},
                    'status': {'$ref': '#/definitions/McpToolCallStatus'},
                    'tool': {'type': 'string'},
                    'type': {'enum': ['mcpToolCall'], 'type': 'string'},
                },
                'required': ['arguments', 'id', 'server', 'status', 'tool', 'type'],
                'type': 'object',
            },
            {
                'properties': {
                    'arguments': True,
                    'contentItems': {
                        'items': {'$ref': '#/definitions/DynamicToolCallOutputContentItem'},
                        'type': ['array', 'null'],
                    },
                    'durationMs': {'type': ['integer', 'null']},
                    'id': {'type': 'string'},
                    'namespace': {'type': ['string', 'null']},
                    'status': {'$ref': '#/definitions/DynamicToolCallStatus'},
                    'success': {'type': ['boolean', 'null']},
                    'tool': {'type': 'string'},
                    'type': {'enum': ['dynamicToolCall'], 'type': 'string'},
                },
                'required': ['arguments', 'id', 'status', 'tool', 'type'],
                'type': 'object',
            },
            {
                'properties': {
                    'agentsStates': {
                        'additionalProperties': {'$ref': '#/definitions/CollabAgentState'},
                        'type': 'object',
                    },
                    'id': {'type': 'string'},
                    'model': {'type': ['string', 'null']},
                    'prompt': {'type': ['string', 'null']},
                    'reasoningEffort': {'anyOf': [{'$ref': '#/definitions/ReasoningEffort'}, {'type': 'null'}]},
                    'receiverThreadIds': {'items': {'type': 'string'}, 'type': 'array'},
                    'senderThreadId': {'type': 'string'},
                    'status': {'allOf': [{'$ref': '#/definitions/CollabAgentToolCallStatus'}]},
                    'tool': {'allOf': [{'$ref': '#/definitions/CollabAgentTool'}]},
                    'type': {'enum': ['collabAgentToolCall'], 'type': 'string'},
                },
                'required': [
                    'agentsStates',
                    'id',
                    'receiverThreadIds',
                    'senderThreadId',
                    'status',
                    'tool',
                    'type',
                ],
                'type': 'object',
            },
            {
                'properties': {
                    'agentPath': {'type': 'string'},
                    'agentThreadId': {'type': 'string'},
                    'id': {'type': 'string'},
                    'kind': {'$ref': '#/definitions/SubAgentActivityKind'},
                    'model': {'type': ['string', 'null']},
                    'reasoningEffort': {'anyOf': [{'$ref': '#/definitions/ReasoningEffort'}, {'type': 'null'}]},
                    'type': {'enum': ['subAgentActivity'], 'type': 'string'},
                },
                'required': ['agentPath', 'agentThreadId', 'id', 'kind', 'type'],
                'type': 'object',
            },
            {
                'properties': {
                    'action': {'anyOf': [{'$ref': '#/definitions/WebSearchAction'}, {'type': 'null'}]},
                    'id': {'type': 'string'},
                    'query': {'type': 'string'},
                    'results': {'items': True, 'type': ['array', 'null']},
                    'type': {'enum': ['webSearch'], 'type': 'string'},
                },
                'required': ['id', 'query', 'type'],
                'type': 'object',
            },
            {
                'properties': {
                    'id': {'type': 'string'},
                    'path': {'$ref': '#/definitions/LegacyAppPathString'},
                    'type': {'enum': ['imageView'], 'type': 'string'},
                },
                'required': ['id', 'path', 'type'],
                'type': 'object',
            },
            {
                'properties': {
                    'durationMs': {'minimum': 0.0, 'type': 'integer'},
                    'id': {'type': 'string'},
                    'type': {'enum': ['sleep'], 'type': 'string'},
                },
                'required': ['durationMs', 'id', 'type'],
                'type': 'object',
            },
            {
                'anyOf': [
                    {
                        'properties': {'fileId': {'type': 'string'}},
                        'required': ['fileId'],
                        'type': 'object',
                    },
                    {
                        'properties': {'result': {'type': 'string'}},
                        'required': ['result'],
                        'type': 'object',
                    },
                ],
                'properties': {
                    'failure': {
                        'anyOf': [{'$ref': '#/definitions/ImageGenerationFailure'}, {'type': 'null'}],
                    },
                    'generationId': {'type': ['string', 'null']},
                    'id': {'type': 'string'},
                    'imageMetadata': {'additionalProperties': True, 'type': 'object'},
                    'inputImages': {
                        'items': {'$ref': '#/definitions/ImageGenerationInputImage'},
                        'type': 'array',
                    },
                    'revisedPrompt': {'type': ['string', 'null']},
                    'savedPath': {'anyOf': [{'$ref': '#/definitions/AbsolutePathBuf'}, {'type': 'null'}]},
                    'status': {'type': 'string'},
                    'transparentBackground': {'type': ['boolean', 'null']},
                    'type': {'enum': ['imageGeneration'], 'type': 'string'},
                },
                'required': ['id', 'status', 'type'],
                'type': 'object',
            },
            {
                'properties': {
                    'id': {'type': 'string'},
                    'review': {'type': 'string'},
                    'type': {'enum': ['enteredReviewMode'], 'type': 'string'},
                },
                'required': ['id', 'review', 'type'],
                'type': 'object',
            },
            {
                'properties': {
                    'id': {'type': 'string'},
                    'review': {'type': 'string'},
                    'type': {'enum': ['exitedReviewMode'], 'type': 'string'},
                },
                'required': ['id', 'review', 'type'],
                'type': 'object',
            },
            {
                'properties': {
                    'id': {'type': 'string'},
                    'type': {'enum': ['contextCompaction'], 'type': 'string'},
                },
                'required': ['id', 'type'],
                'type': 'object',
            },
        ],
        'properties': {
            'completedAtMs': {'type': ['integer', 'null']},
            'startedAtMs': {'type': ['integer', 'null']},
        },
        'type': 'object',
    },
    'ThreadItemEntry': {
        'properties': {
            'completedAtMs': {'type': ['integer', 'null']},
            'item': {'$ref': '#/definitions/ThreadItem'},
            'outputDeferred': {'type': 'boolean'},
            'startedAtMs': {'type': ['integer', 'null']},
            'turnId': {'type': 'string'},
        },
        'required': ['item', 'turnId'],
        'type': 'object',
    },
    'ThreadReadState': {
        'properties': {
            'firstUnread': {'anyOf': [{'$ref': '#/definitions/ThreadUnreadPosition'}, {'type': 'null'}]},
            'revision': {'type': 'string'},
        },
        'required': ['revision'],
        'type': 'object',
    },
    'ThreadSection': {
        'properties': {
            'appearance': {'anyOf': [{'$ref': '#/definitions/ThreadSectionAppearance'}, {'type': 'null'}]},
            'id': {'type': 'string'},
            'name': {'type': 'string'},
        },
        'required': ['id', 'name'],
        'type': 'object',
    },
    'ThreadSectionAppearance': {
        'properties': {'color': {'type': ['string', 'null']}, 'icon': {'type': ['string', 'null']}},
        'type': 'object',
    },
    'ThreadSettings': {
        'properties': {
            'activePermissionProfile': {'anyOf': [{'$ref': '#/definitions/ActivePermissionProfile'}, {'type': 'null'}]},
            'approvalPolicy': {'$ref': '#/definitions/AskForApproval'},
            'approvalsReviewer': {'$ref': '#/definitions/ApprovalsReviewer'},
            'collaborationMode': {'$ref': '#/definitions/CollaborationMode'},
            'cwd': {'$ref': '#/definitions/AbsolutePathBuf'},
            'disabledPluginIds': {'items': {'type': 'string'}, 'type': 'array'},
            'effort': {'anyOf': [{'$ref': '#/definitions/ReasoningEffort'}, {'type': 'null'}]},
            'environments': {
                'items': {'$ref': '#/definitions/ThreadEnvironment'},
                'type': ['array', 'null'],
            },
            'model': {'type': 'string'},
            'modelProvider': {'type': 'string'},
            'multiAgentMode': {'allOf': [{'$ref': '#/definitions/MultiAgentMode'}]},
            'personality': {'anyOf': [{'$ref': '#/definitions/Personality'}, {'type': 'null'}]},
            'sandboxPolicy': {'$ref': '#/definitions/SandboxPolicy'},
            'serviceTier': {'type': ['string', 'null']},
            'summary': {'anyOf': [{'$ref': '#/definitions/ReasoningSummary'}, {'type': 'null'}]},
        },
        'required': [
            'approvalPolicy',
            'approvalsReviewer',
            'collaborationMode',
            'cwd',
            'model',
            'modelProvider',
            'sandboxPolicy',
        ],
        'type': 'object',
    },
    'ThreadSource': {'type': 'string'},
    'ThreadStatus': {
        'oneOf': [
            {
                'properties': {'type': {'enum': ['notLoaded'], 'type': 'string'}},
                'required': ['type'],
                'type': 'object',
            },
            {
                'properties': {'type': {'enum': ['idle'], 'type': 'string'}},
                'required': ['type'],
                'type': 'object',
            },
            {
                'properties': {'type': {'enum': ['systemError'], 'type': 'string'}},
                'required': ['type'],
                'type': 'object',
            },
            {
                'properties': {
                    'activeFlags': {'items': {'$ref': '#/definitions/ThreadActiveFlag'}, 'type': 'array'},
                    'type': {'enum': ['active'], 'type': 'string'},
                },
                'required': ['activeFlags', 'type'],
                'type': 'object',
            },
        ],
    },
    'ThreadUnreadPosition': {
        'oneOf': [
            {
                'properties': {'type': {'enum': ['threadStart'], 'type': 'string'}},
                'required': ['type'],
                'type': 'object',
            },
            {
                'properties': {'turnId': {'type': 'string'}, 'type': {'enum': ['turn'], 'type': 'string'}},
                'required': ['turnId', 'type'],
                'type': 'object',
            },
        ],
    },
    'TrustedContacts': {'enum': ['check', 'skip'], 'type': 'string'},
    'Turn': {
        'properties': {
            'completedAt': {'type': ['integer', 'null']},
            'durationMs': {'type': ['integer', 'null']},
            'error': {'anyOf': [{'$ref': '#/definitions/TurnError'}, {'type': 'null'}]},
            'id': {'type': 'string'},
            'items': {'items': {'$ref': '#/definitions/ThreadItem'}, 'type': 'array'},
            'itemsView': {'allOf': [{'$ref': '#/definitions/TurnItemsView'}]},
            'rootTurnId': {'type': ['string', 'null']},
            'startedAt': {'type': ['integer', 'null']},
            'status': {'$ref': '#/definitions/TurnStatus'},
        },
        'required': ['id', 'items', 'status'],
        'type': 'object',
    },
    'TurnError': {
        'properties': {
            'additionalDetails': {'type': ['string', 'null']},
            'codexErrorInfo': {'anyOf': [{'$ref': '#/definitions/CodexErrorInfo'}, {'type': 'null'}]},
            'message': {'type': 'string'},
            'misalignment': {
                'anyOf': [{'$ref': '#/definitions/MisalignmentErrorDetails'}, {'type': 'null'}],
            },
        },
        'required': ['message'],
        'type': 'object',
    },
    'TurnItemsView': {
        'oneOf': [
            {'enum': ['notLoaded'], 'type': 'string'},
            {'enum': ['summary'], 'type': 'string'},
            {'enum': ['full'], 'type': 'string'},
        ],
    },
    'TurnStatus': {'enum': ['completed', 'interrupted', 'failed', 'inProgress'], 'type': 'string'},
    'TurnsPage': {
        'properties': {
            'backwardsCursor': {'type': ['string', 'null']},
            'data': {'items': {'$ref': '#/definitions/Turn'}, 'type': 'array'},
            'nextCursor': {'type': ['string', 'null']},
        },
        'required': ['data'],
        'type': 'object',
    },
    'UserInput': {
        'oneOf': [
            {
                'properties': {
                    'text': {'type': 'string'},
                    'text_elements': {'items': {'$ref': '#/definitions/TextElement'}, 'type': 'array'},
                    'type': {'enum': ['text'], 'type': 'string'},
                },
                'required': ['text', 'type'],
                'type': 'object',
            },
            {
                'anyOf': [
                    {
                        'properties': {'url': {'type': 'string'}},
                        'required': ['url'],
                        'type': 'object',
                    },
                    {
                        'properties': {'fileId': {'type': 'string'}},
                        'required': ['fileId'],
                        'type': 'object',
                    },
                ],
                'properties': {
                    'detail': {'anyOf': [{'$ref': '#/definitions/ImageDetail'}, {'type': 'null'}]},
                    'type': {'enum': ['image'], 'type': 'string'},
                },
                'required': ['type'],
                'type': 'object',
            },
            {
                'properties': {
                    'detail': {'anyOf': [{'$ref': '#/definitions/ImageDetail'}, {'type': 'null'}]},
                    'path': {'type': 'string'},
                    'type': {'enum': ['localImage'], 'type': 'string'},
                },
                'required': ['path', 'type'],
                'type': 'object',
            },
            {
                'anyOf': [
                    {
                        'properties': {'url': {'type': 'string'}},
                        'required': ['url'],
                        'type': 'object',
                    },
                    {
                        'properties': {'fileId': {'type': 'string'}},
                        'required': ['fileId'],
                        'type': 'object',
                    },
                ],
                'properties': {'type': {'enum': ['audio'], 'type': 'string'}},
                'required': ['type'],
                'type': 'object',
            },
            {
                'properties': {
                    'path': {'type': 'string'},
                    'type': {'enum': ['localAudio'], 'type': 'string'},
                },
                'required': ['path', 'type'],
                'type': 'object',
            },
            {
                'properties': {
                    'name': {'type': 'string'},
                    'path': {'type': 'string'},
                    'type': {'enum': ['skill'], 'type': 'string'},
                },
                'required': ['name', 'path', 'type'],
                'type': 'object',
            },
            {
                'properties': {
                    'name': {'type': 'string'},
                    'path': {'type': 'string'},
                    'type': {'enum': ['mention'], 'type': 'string'},
                },
                'required': ['name', 'path', 'type'],
                'type': 'object',
            },
        ],
    },
    'WebSearchAction': {
        'oneOf': [
            {
                'properties': {
                    'queries': {'items': {'type': 'string'}, 'type': ['array', 'null']},
                    'query': {'type': ['string', 'null']},
                    'type': {'enum': ['search'], 'type': 'string'},
                },
                'required': ['type'],
                'type': 'object',
            },
            {
                'properties': {
                    'type': {'enum': ['openPage'], 'type': 'string'},
                    'url': {'type': ['string', 'null']},
                },
                'required': ['type'],
                'type': 'object',
            },
            {
                'properties': {
                    'pattern': {'type': ['string', 'null']},
                    'type': {'enum': ['findInPage'], 'type': 'string'},
                    'url': {'type': ['string', 'null']},
                },
                'required': ['type'],
                'type': 'object',
            },
            {
                'properties': {'type': {'enum': ['other'], 'type': 'string'}},
                'required': ['type'],
                'type': 'object',
            },
        ],
    },
}
