import { ChangeDetectorRef, Component, inject } from '@angular/core';
import { ActivatedRoute } from '@angular/router';
import { FormBuilder, FormControl, FormGroup, ReactiveFormsModule } from '@angular/forms';
import { AllocatingService } from '../allocating.service';
import { Allocation } from '../allocation';
import { MatStepperModule, StepperOrientation } from '@angular/material/stepper';
import { map, Observable } from 'rxjs';
import { BreakpointObserver } from '@angular/cdk/layout';
import { AsyncPipe } from '@angular/common';
import { MatFormFieldModule } from '@angular/material/form-field';
import { MatInputModule } from '@angular/material/input';
import { MatButtonModule } from '@angular/material/button';
import { MatIcon } from '@angular/material/icon';
import { AllocationParsingService } from '../allocation-parsing.service';

@Component({
  imports: [MatFormFieldModule, MatButtonModule, MatInputModule, ReactiveFormsModule, MatIcon, MatStepperModule, AsyncPipe],
  selector: 'app-parse',
  styleUrl: './parse.scss',
  templateUrl: './parse.html',
})
export class Parse {
  route: ActivatedRoute = inject(ActivatedRoute);
  allocatingService: AllocatingService = inject(AllocatingService);
  changeDetectorRef: ChangeDetectorRef = inject(ChangeDetectorRef);
  allocationParsingService: AllocationParsingService = inject(AllocationParsingService);
  allocationId: number;
  allocation: Allocation | undefined;
  stepperOrientation: Observable<StepperOrientation>;
  filename = '';
  data = [''];
  private _formBuilder = inject(FormBuilder);
  manualFormGroup = this._formBuilder.group({
    emailCtrl: '',
  });
  manualForm = new FormGroup({
    emails: new FormControl(''),
  });

  constructor() {
    const breakpointObserver = inject(BreakpointObserver);
    this.stepperOrientation = breakpointObserver
      .observe('(min-width: 800px)')
      .pipe(map(({ matches }) => (matches ? 'horizontal' : 'vertical')));

    this.allocationId = parseInt(this.route.snapshot.params['id']);
    this.allocatingService.getAllocationById(this.allocationId).then((allocation) => {
      this.allocation = new Allocation(allocation);
      this.changeDetectorRef.markForCheck();
    });
  }

  submitManualAddresses() {
    this.allocatingService.submitEmailAddresses(
      this.manualForm.value.emails ?? '',
    );
  }

  onFileSelected(event: any) {
    const file: File = event.target.files[0];
    this.filename = file.name;
    const fileReader = new FileReader();
    fileReader.readAsText(file, 'UTF-8');
    fileReader.onload = () => {
      this.data = (<string>fileReader.result).trim().split(",");
    };
    fileReader.onerror = (error) => {
      console.log(error);
    };
  }
  
  downloadAllocation() {
    const parsedAllocation = this.allocationParsingService.doAllocationParsing(this.data,this.allocation);
    const blob = new Blob([JSON.stringify(parsedAllocation)], {
      type: 'application/json',
    });
    this.allocationParsingService.saveAs(blob, `allocation${this.allocationId}.txt`);
  }
  
}
