/* Read-only import inspection and declaration preparation; commits remain signed. */
(function () {
  "use strict";
  const root = document.getElementById("investmentsApp");
  if (!root) return;
  let context = null, imported = null, wizard = null;
  const $ = id => document.getElementById(id);
  const input = (name, title, value, attributes) => `<label class="form-field"><span>${context.esc(title)}</span><input name="${context.esc(name)}" value="${context.esc(value || "")}" ${attributes || ""}></label>`;
  const check = (name, title, checked, required) => `<label class="inv-check"><input type="checkbox" name="${name}" ${checked ? "checked" : ""} ${required ? "required" : ""}><span>${context.esc(title)}</span></label>`;
  const errorBox = '<div id="invFormError" class="inv-notice" role="alert" hidden></div>';
  const options = (items, selected) => items.map(([value, label]) => `<option value="${context.esc(value)}" ${value === selected ? "selected" : ""}>${context.esc(label)}</option>`).join("");
  function select(name, title, items, selected) {
    return `<label class="form-field"><span>${context.esc(title)}</span><select name="${context.esc(name)}" required>${options(items, selected)}</select></label>`;
  }
  function importForm() {
    imported = null;
    context.openDialog("Імпорт інвестицій", `<form id="invImportForm" class="inv-form"><p class="inv-note">Підтримуємо повний CSV ZIP-пакет, канонічний XLSX-експорт або CSV за нашим шаблоном. Завантаження й preview нічого не записують: потрібні явне зіставлення та підтвердження.</p><label class="form-field"><span>Файл CSV, ZIP або XLSX · до 8 MB</span><input type="file" name="file" accept=".csv,.zip,.xlsx,text/csv,application/zip,application/vnd.openxmlformats-officedocument.spreadsheetml.sheet" required></label>
      <fieldset><legend>Формат окремого CSV</legend>
        ${select("delimiter", "Роздільник CSV", [[",", "Кома (,)"] , [";", "Крапка з комою (;)"], ["\t", "Табуляція"]], ",")}
        ${select("decimal_separator", "Десятковий знак CSV", [[".", "Крапка (.)"], [",", "Кома (,)"]], ".")}
        <p class="inv-note">CSV: UTF-8, з BOM або без нього. Дати — лише ISO YYYY-MM-DD, наприклад 2025-01-31. Не вгадуємо локальний формат дат чи чисел; десятковий знак має відрізнятися від роздільника. Для канонічних ZIP і XLSX ці налаштування не застосовуються.</p>
      </fieldset><a href="${context.esc(root.dataset.exportUrl)}?format=template" download>Завантажити шаблон CSV</a>${errorBox}<button class="primary-btn" type="submit">Прочитати та перевірити файл</button></form>`);
  }
  function undoForm() {
    const batches = context.data.import_batches || [];
    if (!batches.length) return;
    const available = batches.filter(row => row.can_undo).map(row => [row.id, `${row.created_at.slice(0, 10)} · ${row.event_count} операцій · ${row.id.slice(0, 8)}`]);
    $("invDialogBody").insertAdjacentHTML("beforeend", `<section class="inv-form"><h3>Пакети імпорту</h3>${batches.map(row => `<p class="inv-note" data-import-batch="${context.esc(row.id)}">${context.esc(row.id.slice(0, 8))} · ${row.event_count} операцій · ${row.status === "undone" ? "скасовано" : "записано"}</p>`).join("")}${available.length ? `<form id="invUndoForm" class="inv-form">${select("batch_id", "Скасувати пакет", available)}<p class="inv-warning">Спершу перевіримо залежні операції, зміни й ціни. Безпечно скасовуємо лише власні ефекти пакета, разом із проведеннями. Старі звіти, файли та аудит залишаються; потрібне окреме підтвердження.</p><div id="invUndoError" class="inv-notice" role="alert" hidden></div><button type="submit" class="ghost-action">Перевірити скасування</button></form>` : '<p class="inv-note">Для старих пакетів без повного індексу ефектів та недоступних пакетів скасування не пропонується.</p>'}</section>`);
  }
  async function prepareUndo(form, isCurrent) {
    try { await context.preview({ action: "import_undo", data: { batch_id: form.elements.batch_id.value } }); }
    catch (error) { const box = isCurrent() && $("invUndoError"); if (box) { box.hidden = false; box.textContent = error.message; } }
  }
  async function inspectImport(form, isCurrent) {
    const file = form.elements.file.files[0];
    if (!file || file.size > 8 * 1024 * 1024) throw new Error("Оберіть CSV, ZIP або XLSX не більше 8 MB.");
    const bytes = new Uint8Array(await file.arrayBuffer());
    if (!isCurrent()) return;
    const chunks = [];
    for (let index = 0; index < bytes.length; index += 16384) chunks.push(String.fromCharCode(...bytes.subarray(index, index + 16384)));
    const result = await context.request(root.dataset.importUrl, {
      filename: file.name, content: btoa(chunks.join("")),
      delimiter: form.elements.delimiter.value,
      decimal_separator: form.elements.decimal_separator.value
    });
    if (!isCurrent()) return;
    imported = result;
    // A full restore can also create accounts, instruments or prices. Never
    // present those side effects as a selection of statement rows.
    imported.selectRows = root.classList.contains('capital-ready') && /\.(csv|zip)$/i.test(file.name) &&
      Object.entries(result.package).every(([key, values]) => key === 'events' || !values.length);
    mappingForm();
  }
  function mappingRows(kind, references) {
    const targets = context.data[kind];
    const metadata = imported.package[kind] || [];
    return references.map((sourceId, index) => {
      const source = metadata.find(row => row.id === sourceId);
      const available = [["", "Оберіть призначення"], ...targets.map(row => [row.id, row.name || row.isin || row.id])];
      if (source) available.push(["__new__", `Створити новий: ${source.name || source.isin || sourceId}`]);
      const selected = targets.some(row => row.id === sourceId) ? sourceId : source ? "__new__" : "";
      return select(`${kind}_${index}`, `${source ? source.name || source.isin || sourceId : sourceId} · з файлу`, available, selected);
    }).join("");
  }
  function mappingForm() {
    const refs = imported.references;
    const note = imported.selectRows
      ? 'Далі виберіть операції. Сервер перевірить вибрані рядки на дублікати, послідовність, лоти, залишки та курси. Запис відбудеться лише після підтвердження.'
      : 'Сервер ще раз перевірить дублікати, послідовність, лоти, cash та курси. Пакет застосовується цілком або не застосовується зовсім; перед записом буде окреме підтвердження.';
    context.openDialog("Зіставлення імпорту", `<form id="invImportMapForm" class="inv-form"><p class="inv-note">У файлі ${context.esc(imported.row_count)} операцій. Ідентифікатори власника з файлу не надають доступу. Оберіть власні рахунки та інструменти або явно створіть нові з метаданих пакета.</p><fieldset><legend>Рахунки</legend>${mappingRows("accounts", refs.accounts)}</fieldset><fieldset><legend>Інструменти</legend>${mappingRows("instruments", refs.instruments)}</fieldset><p class="inv-note">${note}</p>${errorBox}<button class="primary-btn" type="submit">${imported.selectRows ? 'Вибрати операції' : 'Перевірити пакет перед записом'}</button></form>`);
  }
  async function prepareImport(form) {
    const mappings = {};
    for (const kind of ["accounts", "instruments"]) {
      mappings[kind] = {};
      imported.references[kind].forEach((sourceId, index) => {
        const value = form.elements[`${kind}_${index}`].value;
        if (!value) throw new Error("Зіставте кожен рахунок та інструмент.");
        mappings[kind][sourceId] = value === "__new__" ? crypto.randomUUID() : value;
      });
    }
    form.querySelectorAll("option").forEach(option => option.toggleAttribute("selected", option.selected));
    const restored = form.cloneNode(true);
    restored.querySelector('[type="submit"]').disabled = false;
    await context.preview({ action: "import", data: { package: imported.package, account_map: mappings.accounts, instrument_map: mappings.instruments } }, restored.outerHTML, imported.selectRows);
  }
  function wizardStart() {
    wizard = {year:String(new Date().getFullYear()),mode:"preview",profile:{},declaration_evidence:{},step:0};
    profileForm();
  }
  const wizardTitles = ["Рік і резидентність", "Джерела", "Типи доходів", "Податкова історія", "Дані для декларації"];
  function profileForm() {
    const p=wizard.profile,e=wizard.declaration_evidence,s=wizard.step;
    let body="";
    if(s===0) body=select("year","Звітний рік",Array.from({length:3},(_,i)=>{const y=String(new Date().getFullYear()-i);return [y,y];}),wizard.year)+select("mode","Режим",[["preview","Попередній розрахунок"],["for_filing","Для подання · лише після всіх перевірок"]],wizard.mode)+select("tax_residence","Податкове резидентство за обраний рік",[["","Не визначено"],["UA","Україна"],["nonresident","Не резидент України"]],p.tax_residence)+check("tax_residence_confirmed","Підтверджую резидентство саме за цей рік, не лише громадянство",p.tax_residence_confirmed);
    if(s===1) body=`<p class="inv-note">Перевірте всі рахунки й первинні придбання, зокрема минулих років. Відсутня виписка не означає нуль.</p>`+(context.data.accounts||[]).map(a=>`<p>${context.esc(a.name||a.id)}</p>`).join("")+check("all_accounts_confirmed","Враховано всі брокери й усі рахунки",e.all_accounts_confirmed)+check("source_documents_confirmed","Первинні виписки, придбання, комісії та джерела перевірено",e.source_documents_confirmed)+`<p class="inv-note">Якщо документів бракує, закрийте майстер, додайте виписки через «Імпорт» і почніть перевірку заново.</p>`;
    if(s===2) body=`<p class="inv-note">Перевірте продажі, валові дивіденди, відсотки, корпоративні дії, державні папери та спеціальні режими. Тип 4 не визначається лише іноземним брокером. Непідтримані операції залишаються блокерами.</p>`+check("income_types_confirmed","Види доходів і класифікацію перевірено за джерелами",e.income_types_confirmed);
    if(s===3) body=check("prior_loss_confirmed","Залишок збитків попередніх років підтверджено (включно з нулем)",e.prior_loss_confirmed)+input("prior_loss","Підтверджений залишок збитків, грн",e.prior_loss,'inputmode="decimal"')+check("domestic_withholding_confirmed","Утримання українським агентом підтверджено (включно з нулем)",e.domestic_withholding_confirmed)+input("domestic_pit","ПДФО, утриманий українським агентом",e.domestic_pit,'inputmode="decimal"')+input("domestic_levy","Військовий збір, утриманий українським агентом",e.domestic_levy,'inputmode="decimal"')+check("foreign_credit_confirmed","Підтверджую відсутність заявленого іноземного заліку",e.foreign_credit_confirmed)+`<p class="inv-note">Не обирайте підтвердження, якщо право на залік невідоме або заявляється. Іноземне утримання брокером не є автоматичним заліком: потрібні документи та окрема перевірка.</p>`;
    if(s===4) body=input("name","ПІБ платника",p.name,'required maxlength="200"')+input("tax_id","РНОКПП · 10 цифр",p.tax_id,'required pattern="[0-9]{10}" maxlength="10"')+input("address","Реальна податкова адреса",p.address,'maxlength="400"')+[['postal_code','Поштовий індекс'],['region','Область · за потреби'],['district','Район · за потреби'],['city','Місто'],['street','Вулиця'],['building','Будинок'],['apartment','Квартира · за наявності'],['tax_office','Контролюючий орган'],['phone','Телефон · необов’язково'],['email','Email · необов’язково']].map(([k,t])=>input(k,t,p[k],'maxlength="200"')).join("")+check("tax_authority_confirmed","Орган ДПС підтверджено за податковою адресою",e.tax_authority_confirmed)+select("report_type","Тип декларації",[["reporting","Звітна"],["new_reporting","Звітна нова"],["amending","Уточнююча"]],p.report_type||"reporting")+select("taxpayer_category","Категорія платника",[["","Не визначено"],["citizen","Громадянин"],["entrepreneur","Підприємець"],["independent_professional","Незалежна професійна діяльність"]],p.taxpayer_category)+select("filling_by","Хто заповнює",[["","Не визначено"],["self","Самостійно"],["representative","Уповноважена особа"]],p.filling_by)+input("representative_name","ПІБ представника · якщо застосовно",p.representative_name)+input("representative_tax_id","РНОКПП представника · якщо застосовно",p.representative_tax_id)+check("other_income_confirmed","Інші доходи та обов’язкові розділи перевірено",e.other_income_confirmed)+check("no_other_income","Інших доходів/відрахувань поза цим розрахунком немає",e.no_other_income);
    context.openDialog(wizardTitles[s],`<form id="invDeclarationForm" class="inv-form"><p class="inv-wizard-progress">Податковий розрахунок · крок ${s+1} із 7</p><p class="inv-note">Підготовка декларації, не подання до ДПС. Неповні дані залишаються невідомими. Персональні дані лише у приватному файлі на 7 днів, не в URL чи браузерному сховищі.</p>${body}${errorBox}<div class="inv-actions">${s?'<button type="button" data-inv-tool="declaration-back">Назад</button>':''}<button type="submit" class="primary-btn">${s===4?'Розрахувати та перевірити':'Далі'}</button></div></form>`);
    const dialog=$("invDialog");dialog.scrollTop=0;
  }
  async function reviewDeclaration(form, isCurrent) {
    const e=wizard.declaration_evidence,p=wizard.profile;
    for(const el of form.elements){if(!el.name)continue; if(el.type==='checkbox'){if(el.name==='tax_residence_confirmed')p[el.name]=el.checked;else e[el.name]=el.checked;}else if(['prior_loss','domestic_pit','domestic_levy'].includes(el.name)){if(el.value.trim())e[el.name]=el.value.trim();else delete e[el.name];}else if(['year','mode'].includes(el.name))wizard[el.name]=el.value;else p[el.name]=el.value.trim();}
    if(wizard.step<4){wizard.step++;profileForm();return;}
    const response=await context.request(root.dataset.taxUrl,{...wizard,year:Number(wizard.year)});
    if (!isCurrent()) return;
    wizard.revision=response.revision;wizard.source_revisions=response.source_revisions||[];wizard.calculation=response.calculation;
    const r=response.calculation,v=response.declaration_validation,esc=context.esc;
    const labels={unverified_policy:'Податкова методика ще не погоджена',instrument_tax_classification_needs_review:'Класифікація інструментів потребує перевірки',taxpayer_category_missing:'Категорію платника або спосіб заповнення не визначено',declaration_type_missing:'Тип декларації не визначено',unfinished_year:'Рік ще не завершено',residence_unconfirmed:'Резидентство не підтверджено',accounts_unconfirmed:'Не всі рахунки підтверджено',prior_loss_unconfirmed:'Збитки попередніх років невідомі',domestic_withholding_unconfirmed:'Утримання українського агента невідоме',foreign_credit_unconfirmed:'Іноземний залік не підтверджено',other_income_unconfirmed:'Інші доходи не перевірено',source_documents_unconfirmed:'Первинні документи не підтверджено',identity_unverified:'Ідентифікація платника не верифікована',profile_incomplete:'Податкові реквізити неповні',legal_approval_missing:'Немає незалежного погодження податкової методики',current_form_verification_missing:'Чинну редакцію офіційної форми не верифіковано'};
    context.openDialog('Податковий розрахунок · 6 з 7 · Результат',`<form id="invDeclarationConfirmForm" class="inv-form"><p class="inv-warning">${esc(v.label)} · станом на ${esc(v.as_of)}</p><div class="inv-summary" style="display:grid;gap:12px">${[['Дохід від продажів','f1_gross'],['Собівартість','f1_cost'],['Інвестрезультат','sales_result'],['Валові дивіденди','dividend_gross'],['Відсотки','interest_gross'],['ПДФО','pit'],['Військовий збір','levy'],['Іноземний залік','foreign_credit'],['Очікувана сплата · попередньо','total_due']].map(([t,k])=>`<div style="display:flex;flex-direction:column;gap:3px"><small>${esc(t)}</small><strong>${r[k]==null?'Не визначено':context.amount(r[k],'UAH')}</strong></div>`).join('')}</div>${(v.blockers||[]).map(code=>`<p class="inv-warning">${esc(labels[code]||code)} <button type="button" data-inv-wizard-step="${/year|residence/.test(code)?0:/accounts|documents/.test(code)?1:/prior|withholding|credit/.test(code)?3:4}">Перевірити дані</button></p>`).join('')}${(r.warnings||[]).map(w=>`<p class="inv-warning">${esc(w.message||w.code)}</p>`).join('')}<p class="inv-note">Для виправлення поверніться до даних. Відсутні виписки/операції додайте через Імпорт після закриття майстра. PDF не є XML чи електронним поданням.</p>${check('confirmed','Перевірив дані та попередження; завантажую попередній розрахунок',false,true)}${errorBox}<div class="inv-actions"><button type="button" data-inv-tool="declaration-back">До даних</button><button class="primary-btn" type="submit">${wizard.mode==='for_filing'?'Перевірити готовність для подання':'Завантажити розрахунок'}</button></div></form>`);
    $("invDialog").scrollTop=0;
  }
  async function createDeclaration(form, isCurrent) {
    if (!form.elements.confirmed.checked) throw new Error("Підтвердьте перевірені власні дані.");
    wizard.request_id = wizard.request_id || crypto.randomUUID();
    const response = await context.request(root.dataset.reportUrl, { ...wizard, calculation: undefined, year: Number(wizard.year), confirmed: true, source_revisions: wizard.source_revisions, background: false });
    if (!isCurrent()) return;
    if (response.job_id) {
      context.openDialog("Декларація · Формування у фоні", `<p class="inv-note">Можна закрити це вікно. Підготовка продовжиться; після повторного входу завдання й файл будуть у розділі «Податки».</p><div id="invQueuedReportJob" data-job-id="${context.esc(response.job_id)}" role="status">Запит збережено. Очікуємо формування файлів…</div>`);
      root.dispatchEvent(new CustomEvent("vydno:investment-jobs"));
      wizard = null;
      return;
    }
    const target = new URL(response.download_url, location.href);
    if (target.origin !== location.origin) throw new Error("Неприпустима адреса файлу.");
    context.openDialog("Підготовка декларації · 7 з 7 · Розрахунок створено", `<p class="inv-note">Це особистий проєкт інвестиційних даних. Не є офіційною декларацією, не підписаний КЕП, не поданий до ДПС і не підтверджує прийняття. Перевірте всі матеріали з першоджерелами перед використанням.</p><a class="primary-btn" href="${context.esc(target.pathname + target.search)}" download>Завантажити ZIP з проєктом та розрахунком</a><p class="inv-note">Строк дії посилання: ${context.esc(response.expires_at)}. Профіль та податки членів сім’ї сюди не включаються.</p>`);
    wizard = null;
  }
  function help() {
    context.openDialog("Як працюють інвестиції", `<div class="inv-form"><details open><summary>З чого почати</summary><p>Створіть власний брокерський рахунок. Для повного cash-режиму введіть початкові гроші або поповнення перед купівлею. Неповна історія не є підтвердженим балансом.</p></details><details><summary>Відкрита позиція — не реалізований прибуток</summary><p>Купівля створює лот, частковий продаж споживає його частину. Ручна ринкова ціна з датою — лише оцінка капіталу. Для податків використовуються дати операцій, історична собівартість і збережені курси.</p></details><details><summary>Лоти та порядок операцій</summary><p>Зберігайте брокерські звіти. Для однакової дати потрібен явний порядок брокера; система не вгадує його. FIFO — метод облікового розподілу, а не підтвердження податкової відповідності. Переказ позиції зберігає первинні лоти.</p></details><details><summary>Валюти, комісії та НБУ</summary><p>Суми й комісії вводяться десятковими рядками з крапкою у власних валютах. Комісія не підміняє курс. Відсутній історичний курс позначається як pending_rate: значення не замінюється сьогоднішнім курсом чи вигаданим числом.</p></details><details><summary>Поповнення та внутрішні перекази</summary><p>Рух власних грошей — не дохід або витрата на споживання. Для міжвалютного переказу потрібен фактичний курс. Комісії й країна утримання податку фіксуються окремо.</p></details><details><summary>Що потрібно для податків</summary><p>Повна особиста історія, первинні придбання, історичні FX, класифікація інструмента, документи щодо збитків і закордонного податку та підтвердження резидентства. Сімейний капітал не об’єднує особисті декларації. Невідомі фонди або корпоративні виплати потребують перевірки.</p></details><details><summary>Імпорт, експорт та виправлення</summary><p>Спочатку файл читається без запису, потім ви зіставляєте об’єкти та підтверджуєте серверний preview. CSV ZIP — переносимий пакет, XLSX — звіт для читання. Перед виправленням або видаленням система перевіряє всі залежні лоти; операцію, яка робить історію неможливою, не записує.</p></details><details><summary>Файли та межі готовності</summary><p>Проєкт розрахунку не замінює офіційну декларацію та не подається автоматично. Збережені файли захищені вашим входом і строком дії. Профіль платника не записується у localStorage. Подання, КЕП та підтвердження прийняття виконуються окремо.</p></details></div>`);
  }
  root.addEventListener("vydno:investment-tool", event => {
    context = event.detail;
    if (context.name === "import") { importForm(); undoForm(); }
    else if (context.name === "declaration") wizardStart();
    else if (context.name === "help") help();
  });
  root.addEventListener("click", event => {
    const step=event.target.closest("[data-inv-wizard-step]");
    if(step && wizard) {wizard.step=Number(step.dataset.invWizardStep);profileForm();return;}
    if (event.target.closest('[data-inv-tool="declaration-back"]')) { wizard.step=Math.max(0,wizard.step-1); profileForm(); }
  });
  root.addEventListener("submit", async event => {
    const handlers = { invImportForm: inspectImport, invImportMapForm: prepareImport, invUndoForm: prepareUndo, invDeclarationForm: reviewDeclaration, invDeclarationConfirmForm: createDeclaration };
    const handler = handlers[event.target.id];
    if (!handler) return;
    event.preventDefault();
    const isCurrent = context?.captureDialog();
    if (!isCurrent?.()) return;
    const form = event.target, button = form.querySelector('[type="submit"]');
    button.disabled = true;
    try { await handler(form, isCurrent); }
    catch (error) { const box = isCurrent() && $("invFormError"); if (box) { box.hidden = false; box.textContent = error.message; } }
    finally { button.disabled = false; }
  });
  const dialog = $("invDialog");
  dialog.addEventListener("close", () => { if (!dialog.open) { imported = null; wizard = null; context = null; } });
}());
